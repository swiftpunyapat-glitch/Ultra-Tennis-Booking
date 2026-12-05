import { validateResourceRequest, readPricing, readStore } from './_lib/store-settings.js';
import { courtQuote } from './_lib/court-quote.js';
import { financialSnapshot, bookingFinancials, money, storeConfig, resourceError } from '../commerce.js';
import { manualPaymentApproval } from './_lib/payment-verification.js';
import { checkedWriteBatch } from './_lib/checked-write-batch.js';
import { FINAL_ROOM_PASS, finalRoomPassCoversBooking } from './_lib/final-room-pass.js';
// ════════════════════════════════════════════════════════════════════
// POST /api/admin-edit-booking-accounting
// ════════════════════════════════════════════════════════════════════
// Consolidated route for admin operations on a booking
// (operation "delete_booking" was merged in from the former
//  /api/admin-delete-booking route to keep the Vercel function count down):
//
//   operation: "accounting_edit"  (Art-only)
//     Correct wrong booking/payment/accounting status.
//     Body fields: bookingId, accountingType, bookingStatus?, price?,
//                  influencerExpenseAmount?, reason
//
//   operation: "refund"           (branch_manager or above)
//     Process a customer refund.
//     Body fields: bookingId, refundAmount, refundMode, refundReason,
//                  refundNote, incidentType, incidentNote?, releaseSlot?
//
//   operation: "delete_booking"   (owner-only)
//     Permanently delete a booking record + its booking_slot + its
//     Google Calendar event. Body fields: bookingId
//
// Auth rules:
//   • Both operations require a valid adminSession cookie.
//   • "accounting_edit" additionally requires role "owner"
//     (legacy sessions map Art → owner, so behavior is unchanged).
//   • "refund" is allowed for any valid admin.
//
// ─── accounting_edit ───────────────────────────────────────────────
// accountingType values:
//   "normal_paid"      paymentStatus:paid, bookingStatus:confirmed
//   "normal_unpaid"    paymentStatus:unpaid
//   "pending_review"   paymentStatus:pending_review
//   "rejected"         paymentStatus:rejected, bookingStatus:cancelled (forced)
//   "ultra_pass_1"     paymentStatus:package, bookingType:Ultra Pass 1, 310 THB/hr
//   "ultra_pass_2"     paymentStatus:package, bookingType:Ultra Pass 2, 295 THB/hr
//   "influencer_free"  paymentStatus:package, bookingType:Influencer Free, auto Marketing expense
//
// Writes: bookings/{id}, booking_slots/{id}, finance_expenses (influencer_free)
// Does NOT touch: booking date/time, Google Calendar, customer notifications.
//
// ─── refund ────────────────────────────────────────────────────────
// Accounting design:
//   • Original paymentStatus is NEVER changed — revenue preserved in Finance.
//   • refundStatus: "refunded" | "partial_refunded" added as a separate field.
//   • finance_expenses record (category:"Refund") created/updated on today's date
//     (Bangkok UTC+7) so the refund appears in the Finance month it happened,
//     not the original play month.
//   • Idempotency via booking.refundExpenseId — re-refund updates existing expense.
//
// releaseSlot:
//   false (default) — bookingStatus unchanged; slot stays occupied.
//   true            — bookingStatus:"cancelled", booking_slots updated.
//                     available_slots intentionally NOT reopened (admin reviews
//                     machine/safety incidents before re-opening via Slot Manager).
//
// Writes: bookings/{id}, booking_slots/{id} (if releaseSlot), finance_expenses
// Does NOT touch: paymentStatus, price, slipUrl, package fields, Google Calendar.
// ════════════════════════════════════════════════════════════════════

import { DEFAULT_BRANCH_ID, verifySession, requireRole, resolveBranchId, hasBranchAccess, coachSessionFromToken } from './_lib/admin-auth.js';
import { getAdminDb, getAdminAuth, writeAuditLog, revokeGuestAccess } from './_lib/firebase-admin.js';
import { FieldValue }          from 'firebase-admin/firestore';
import { computeQuote }        from './_lib/pricing.js';
import { redeemVoucherUpdate, releaseVoucherUpdate } from './_lib/voucher-engine.js';
import { isCoachAddonV2Booking } from './_lib/coach-addon-v2.js';
import { samePackageType }      from './_lib/package-type.js';
import { belongsToTestSession } from './_lib/test-session.js';
import { revertTestVoucherRedemption } from './_lib/test-voucher.js';
import { confirmCoachAddonV2Payment, releaseCoachAddonV2Hold } from './_lib/coach-addon-v2-store.js';
import { markBookingTest } from './_lib/mark-booking-test.js';
import { pendingRestriction, pendingTargetError, readPendingPolicy } from './_lib/customer-reschedule.js';

// ── Shared constants ──────────────────────────────────────────────
const RESOURCE_ID = 'room1';

function voucherRefForBooking(db, booking) {
  return booking?.voucherLifecycle === 'v2_state' && booking?.voucherCode
    ? db.collection('vouchers').doc(String(booking.voucherCode))
    : null;
}

function redeemReservedVoucher(t, voucherRef, voucherSnap, booking, bookingId) {
  if (!voucherRef) return;
  if (!voucherSnap?.exists) throw new Error('VOUCHER_MISSING');
  const voucher = voucherSnap.data();
  if (voucher.state !== 'reserved' || voucher.reservedBookingId !== bookingId) {
    throw new Error('VOUCHER_CONFLICT');
  }
  t.update(voucherRef, redeemVoucherUpdate(voucher, {
    bookingId, bookingCode: booking.bookingCode,
    lineUserId: booking.lineUserId, timestamp: FieldValue.serverTimestamp(),
  }));
}

// ── Reschedule helpers (ported 1:1 from admin.html) ───────────────
const RESCHED_DATE_RE = /^\d{4}-\d{2}-\d{2}$/;
const RESCHED_TIME_RE = /^\d{2}:\d{2}$/;

// Pending reschedule is a derived state — a flag on a 'rescheduled' booking,
// NOT a raw status (rules enum has no 'pending_reschedule'). admin.html:1233.
function isPendingRescheduleBooking(b) {
  return b?.bookingStatus === 'pending_reschedule' ||
         (b?.bookingStatus === 'rescheduled' && b?.pendingReschedule === true);
}

// Deterministic slot id: room1_<date>_<HHMM> (startTime with ':' stripped).
function reschedSlotId(resourceId, date, startTime) {
  return `${resourceId || RESOURCE_ID}_${date}_${String(startTime).replace(':', '')}`;
}

// ── Multi-hour / half-hour (Phase A + B) helpers ──────────────────
// A booking may hold several slot docs: span-60 docs for fully covered clock
// hours and span-30 docs for the 30-min segment (Phase B). Legacy docs have
// no slotSpanMinutes field → 60 min. Every slot release/update/delete must
// cover ALL segments, so handlers iterate these instead of one reschedSlotId.
const toMin  = t => { const [h, m] = String(t).split(':').map(Number); return h * 60 + (m || 0); };
const toHHMM = min => min >= 1440 ? '00:00' : `${String(Math.floor(min / 60)).padStart(2, '0')}:${String(min % 60).padStart(2, '0')}`;

// Segment a range into {start, span} slot docs (span-60 whole hours + span-30
// halves). Null when the shape is invalid (bad alignment / crosses midnight).
function segmentsOfRange(startTime, durMin) {
  const s = toMin(startTime);
  if (!Number.isFinite(s) || (s % 30 !== 0)) return null;
  if (!Number.isInteger(durMin) || durMin < 30 || durMin % 30 !== 0) return null;
  const end = s + durMin;
  if (end > 1440) return null;
  if (durMin % 60 === 0 && s % 60 !== 0) return null;
  const segs = [];
  let t = s;
  while (t < end) {
    if (t % 60 === 0 && t + 60 <= end) { segs.push({ start: toHHMM(t), span: 60 }); t += 60; }
    else                               { segs.push({ start: toHHMM(t), span: 30 }); t += 30; }
  }
  return segs;
}

// Duration of a stored booking in minutes — durationMinutes when present
// (Phase B), else legacy integer durationHours (Phase A / older) × 60.
function bookingDurationMin(booking) {
  const dm = Number(booking?.durationMinutes);
  if (Number.isInteger(dm) && dm >= 30 && dm <= 360 && dm % 30 === 0) return dm;
  const n = parseInt(booking?.durationHours, 10);
  return ((Number.isInteger(n) && n >= 1 && n <= 6) ? n : 1) * 60;
}

const SPLIT_AMOUNT_FIELDS = [
  'price','amount','finalPrice','originalPrice','basePrice','effectivePrice','qrAmount','packageMinutesUsed','discountAmount',
];
function proportionalBookingSplit(booking, assignedMinutes, totalMinutes) {
  const assigned = {};
  const remainder = {};
  for (const field of SPLIT_AMOUNT_FIELDS) {
    const total = Number(booking?.[field]);
    if (!Number.isFinite(total)) continue;
    const first = field === 'packageMinutesUsed' ? Math.round(total * assignedMinutes / totalMinutes) : money(total * assignedMinutes / totalMinutes);
    assigned[field] = first;
    remainder[field] = money(total - first);
  }
  if (booking.pricingSnapshot) {
    const original = bookingFinancials(booking);
    assigned.pricingSnapshot = { ...original, lines: [], allocation: 'proportional-reschedule' };
    remainder.pricingSnapshot = { ...original, lines: [], allocation: 'proportional-reschedule' };
    for (const key of ['subtotal','promotionDiscount','couponDiscount','total']) {
      const first = money(original[key] * assignedMinutes / totalMinutes);
      assigned.pricingSnapshot[key] = first;
      remainder.pricingSnapshot[key] = money(original[key] - first);
    }
    for (const part of [assigned, remainder]) {
      part.pricingSnapshot.discountTotal = money(part.pricingSnapshot.subtotal - part.pricingSnapshot.total);
      part.pricingSnapshot.couponDiscount = money(part.pricingSnapshot.discountTotal - part.pricingSnapshot.promotionDiscount);
      part.discountAmount = part.pricingSnapshot.discountTotal;
    }
  }
  return { assigned, remainder };
}

// Segments a booking occupies at (date, startTime). Defaults to the booking's
// own date/startTime; reschedule handlers pass the original/new position.
function bookingSegmentsAt(booking, { startTime } = {}) {
  const st = startTime || booking?.startTime;
  if (!st) return [];
  const durationMinutes = bookingDurationMin(booking);
  return booking?.source === 'admin_manual'
    ? (manualSegmentsOfRange(st, durationMinutes) || [])
    : (segmentsOfRange(st, durationMinutes) || []);
}
function bookingSlotIds(booking, { resourceId, date, startTime } = {}) {
  const rid = resourceId || booking?.resourceId || RESOURCE_ID;
  const d   = date       || booking?.date;
  if (!d) return [];
  return bookingSegmentsAt(booking, { startTime }).map(x => reschedSlotId(rid, d, x.start));
}
const endAfterMin = (startTime, durMin) => toHHMM(toMin(startTime) + durMin);

// Ported 1:1 from admin.html:927-935. A booking_slots doc blocks its hour only
// when confirmed, or pending_payment that has not yet expired. Expiry field is
// `expiresAt` (a Firestore Timestamp on the slot doc).
function isLiveBookedSlot(slotData, nowMs = Date.now()) {
  if (!slotData) return false;
  if (['cancelled', 'rescheduled', 'expired', 'completed', 'no_show'].includes(slotData.bookingStatus)) return false;
  if (slotData.bookingStatus === 'confirmed' || slotData.bookingStatus === 'pending_review') return true;
  if (['paid', 'package', 'pending_review'].includes(slotData.paymentStatus)) return true;
  if (slotData.bookingStatus === 'pending_payment') {
    const exp = slotData.expiresAt;
    const expMs = exp && typeof exp.toMillis === 'function' ? exp.toMillis() : null;
    return expMs === null || expMs > nowMs;
  }
  return false;
}

const ULTRA_PACKAGE_TYPES = new Set([
  FINAL_ROOM_PASS.packageType, 'ultra_starter_3', 'ultra_pass_10', 'ultra_pass_20', 'ultra_10', 'ultra_20',
]);
const isEventPassBooking = booking => booking?.isEventBooking === true ||
  String(booking?.packageType || booking?.usedPackageType || '') === 'monstr_event_pass';

function packageMinutesUsed(booking) {
  const explicit = Number(booking?.packageMinutesUsed);
  if (Number.isInteger(explicit) && explicit > 0) return explicit;
  return bookingDurationMin(booking);
}

// Build the exact inverse of the server-side pass deduction.  The booking is
// the idempotency guard: callers only restore while it is still active, and
// mark it restored in the same transaction as the package/slot mutation.
function passRestoreMutation(pkg, booking) {
  const type = String(booking?.packageType || booking?.usedPackageType || pkg?.packageType || '');
  const used = packageMinutesUsed(booking);
  if (!Number.isInteger(used) || used <= 0) throw new Error('PASS_RESTORE_INVALID');
  if (pkg?.packageType && type && !samePackageType(pkg.packageType, type)) throw new Error('PASS_RESTORE_MISMATCH');

  const update = { updatedAt: FieldValue.serverTimestamp() };
  const remaining = Number(pkg?.remainingMinutes);
  // Event Pass is deliberately forfeited on cancellation/deletion. The owner
  // can still use the separate test-reset action after the booking is terminal.
  if (type === 'monstr_event_pass') return null;
  if (ULTRA_PACKAGE_TYPES.has(type)) {
    if (!Number.isFinite(remaining)) throw new Error('PASS_RESTORE_INVALID');
    update.remainingMinutes = remaining + used;
  } else if (type === 'offpeak') {
    if (Number(pkg?.totalMinutes) > 0) {
      if (!Number.isFinite(remaining)) throw new Error('PASS_RESTORE_INVALID');
      update.remainingMinutes = remaining + used;
    }
    const weekKey = isoWeekKeyForDate(booking.date);
    const monthKey = String(booking.date || '').slice(0, 7);
    const weeklyUsage = { ...(pkg?.weeklyUsage || {}) };
    const monthlyUsage = { ...(pkg?.monthlyUsage || {}) };
    weeklyUsage[weekKey] = Math.max(0, (Number(weeklyUsage[weekKey]) || 0) - used);
    monthlyUsage[monthKey] = Math.max(0, (Number(monthlyUsage[monthKey]) || 0) - used);
    update.weeklyUsage = weeklyUsage;
    update.monthlyUsage = monthlyUsage;
  } else {
    throw new Error('PASS_RESTORE_UNSUPPORTED');
  }
  return { update, used, type, oldRemaining: Number.isFinite(remaining) ? remaining : null };
}

function isoWeekKeyForDate(dateISO) {
  const [y, m, d] = String(dateISO || '').split('-').map(Number);
  const dt = new Date(Date.UTC(y, m - 1, d));
  if (!Number.isFinite(dt.getTime())) throw new Error('PASS_RESTORE_INVALID');
  const dayNum = dt.getUTCDay() || 7;
  dt.setUTCDate(dt.getUTCDate() + 4 - dayNum);
  const yearStart = new Date(Date.UTC(dt.getUTCFullYear(), 0, 1));
  const weekNo = Math.ceil((((dt - yearStart) / 86400000) + 1) / 7);
  return `${dt.getUTCFullYear()}-W${String(weekNo).padStart(2, '0')}`;
}

const slotClaimRef = (db, slotId) => db.collection('booking_slot_claims').doc(slotId);

function claimOwnsBooking(claimSnap, slotData, bookingId, bookingCode) {
  if (claimSnap?.exists) return claimSnap.data().bookingId === bookingId;
  return slotData && (slotData.bookingId === bookingId || slotData.bookingCode === bookingCode);
}

function setClaimStatus(t, db, slotId, claimSnap, slotData, booking, bookingId, status) {
  const ref = slotClaimRef(db, slotId);
  if (claimSnap?.exists) {
    t.update(ref, { status, updatedAt: FieldValue.serverTimestamp() });
    return;
  }
  t.set(ref, {
    bookingId,
    bookingCode: booking.bookingCode,
    branchId: resolveBranchId(booking),
    resourceId: booking.resourceId || RESOURCE_ID,
    status,
    date: slotData?.date || booking.date,
    hour: slotData?.hour || booking.startTime,
    slotSpanMinutes: slotData?.slotSpanMinutes || 60,
    createdAt: FieldValue.serverTimestamp(),
    updatedAt: FieldValue.serverTimestamp(),
  });
}

// ── accounting_edit constants ─────────────────────────────────────
const VALID_ACCOUNTING_TYPES = [
  'normal_paid', 'normal_unpaid', 'pending_review', 'rejected',
  'ultra_pass_1', 'ultra_pass_2', 'influencer_free',
];

// ── refund constants ──────────────────────────────────────────────
const VALID_REFUND_REASONS = [
  'machine_issue', 'safety_incident', 'customer_request',
  'admin_mistake', 'duplicate_payment', 'other',
];
const VALID_INCIDENT_TYPES = [
  'machine_malfunction', 'ball_hit_customer', 'room_issue',
  'booking_error', 'none', 'other',
];
const VALID_REFUND_MODES   = ['full_refund', 'partial_refund'];
const NOTES_REQUIRED_FOR   = new Set(['machine_issue', 'safety_incident']);

// ── Shared helpers ────────────────────────────────────────────────
function parseBody(req) {
  if (req.body && typeof req.body === 'object') return req.body;
  try { return JSON.parse(req.body); } catch { return null; }
}

// ── Google Calendar OAuth — exchange refresh token for access token ──
// Mirrors the same logic as api/gcal.js (that function is not exported).
// Returns null on failure — caller treats null as "skip Calendar delete".
async function getCalendarAccessToken() {
  const { GOOGLE_CLIENT_ID, GOOGLE_CLIENT_SECRET, GOOGLE_REFRESH_TOKEN } = process.env;
  if (!GOOGLE_CLIENT_ID || !GOOGLE_CLIENT_SECRET || !GOOGLE_REFRESH_TOKEN) return null;
  const params = new URLSearchParams({
    grant_type:    'refresh_token',
    client_id:     GOOGLE_CLIENT_ID,
    client_secret: GOOGLE_CLIENT_SECRET,
    refresh_token: GOOGLE_REFRESH_TOKEN,
  });
  try {
    const res = await fetch('https://oauth2.googleapis.com/token', {
      method:  'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body:    params.toString(),
    });
    if (!res.ok) return null;
    const data = await res.json();
    return data.access_token || null;
  } catch {
    return null;
  }
}

// ── Delete a Google Calendar event by ID ────────────────────────────
// Returns true on success (204) or already-gone (404).
// Returns false on token failure or any other API error.
// Caller treats false as a hard stop — see handleDeleteBooking Step 1.
// sendUpdates=all — notifies BaiMon of cancellation.
async function deleteCalendarEvent(eventId, sendUpdates = 'all') {
  const calendarId = process.env.GOOGLE_CALENDAR_ID;
  if (!calendarId || !eventId) return true; // nothing to delete

  const accessToken = await getCalendarAccessToken();
  if (!accessToken) {
    console.error('[delete-booking] calendar: could not obtain access token');
    return false;
  }

  const url = `https://www.googleapis.com/calendar/v3/calendars/${encodeURIComponent(calendarId)}/events/${encodeURIComponent(eventId)}?sendUpdates=${sendUpdates}`;
  try {
    const res = await fetch(url, {
      method:  'DELETE',
      headers: { 'Authorization': `Bearer ${accessToken}` },
    });
    if (res.status === 204 || res.status === 404) return true;
    const preview = await res.text().catch(() => '');
    console.error(`[delete-booking] calendar delete failed — status:${res.status}`, preview.slice(0, 200));
    return false;
  } catch (e) {
    console.error('[delete-booking] calendar delete threw:', e.message);
    return false;
  }
}

// Compute booking duration in hours from stored field or from HH:MM times.
function calcDurationHours(booking) {
  const stored = Number(booking.durationHours);
  if (stored > 0) return stored;
  if (booking.startTime && booking.endTime) {
    const [sh, sm] = booking.startTime.split(':').map(Number);
    const [eh, em] = booking.endTime.split(':').map(Number);
    const mins = (eh * 60 + em) - (sh * 60 + sm);
    if (mins > 0) return mins / 60;
  }
  return 1;
}

// Bangkok date (UTC+7) for refund expense records.
function bangkokDateISO() {
  const now = new Date(Date.now() + 7 * 3600 * 1000);
  return now.toISOString().slice(0, 10);
}

// Snapshot accounting fields for reversibility audit.
function snapshotAccountingFields(b) {
  return {
    bookingStatus:            b.bookingStatus            ?? null,
    paymentStatus:            b.paymentStatus            ?? null,
    price:                    b.price                    ?? null,
    bookingType:              b.bookingType              ?? null,
    packageType:              b.packageType              ?? null,
    packageUsageValuePerHour: b.packageUsageValuePerHour ?? null,
    packageUsageValueTotal:   b.packageUsageValueTotal   ?? null,
    isInfluencerBooking:      b.isInfluencerBooking      ?? false,
    influencerExpenseAmount:  b.influencerExpenseAmount  ?? null,
    influencerExpenseId:      b.influencerExpenseId      ?? null,
  };
}

// Snapshot refund fields for reversibility audit.
function snapshotRefundFields(b) {
  return {
    refundStatus:    b.refundStatus    ?? null,
    refundAmount:    b.refundAmount    ?? null,
    refundReason:    b.refundReason    ?? null,
    refundNote:      b.refundNote      ?? null,
    incidentType:    b.incidentType    ?? null,
    incidentNote:    b.incidentNote    ?? null,
    refundedBy:      b.refundedBy      ?? null,
    refundExpenseId: b.refundExpenseId ?? null,
  };
}

// ── Main handler ──────────────────────────────────────────────────
export default async function handler(req, res) {
  if (req.method !== 'POST') {
    return res.status(405).json({ ok: false, error: 'Method not allowed' });
  }

  const body = parseBody(req);
  if (!body) return res.status(400).json({ ok: false, error: 'Invalid request body' });

  // ── Route by operation ────────────────────────────────────────────
  const operation = body.operation || 'accounting_edit';

  const VALID_OPERATIONS = ['accounting_edit', 'refund', 'mark_paid', 'approve_slip', 'reject_payment', 'delete_booking', 'reschedule_park', 'reschedule_assign', 'reschedule_cancel', 'assign_coach', 'coach_lesson_update', 'coach_payout_paid', 'manual_create', 'manual_quote', 'calendar_sync_fields', 'test_session_purge', 'mark_booking_test'];
  if (!VALID_OPERATIONS.includes(operation)) {
    return res.status(400).json({ ok: false, error: `Invalid operation. Must be one of: ${VALID_OPERATIONS.join(', ')}.` });
  }

  // ── Auth: admin session cookie, or (coach_lesson_update only) a LINE-
  //    derived Firebase ID token — Coach V2 replaces the PIN cookie.
  // Token FIRST for coach_lesson_update: an admin's cookie in the same
  // browser must not hijack the coach's own action (see admin-ops note). ──
  let session = null;
  if (operation === 'coach_lesson_update' && typeof body.idToken === 'string') {
    try {
      session = await coachSessionFromToken(body.idToken, { auth: getAdminAuth(), db: getAdminDb() });
    } catch (e) { console.error('[coach token]', e.message); }
  }
  if (!session) session = verifySession(req);
  if (!session) return res.status(401).json({ ok: false, error: 'Unauthorized' });
  const adminName = session.name;

  if (operation === 'mark_booking_test' && (session.name !== 'Art' || session.role !== 'owner')) {
    return res.status(403).json({ ok: false, error: 'Only Art (owner) can mark a booking as test' });
  }

  const financialApprovalOperations = new Set([
    'refund', 'mark_paid', 'approve_slip', 'reject_payment', 'coach_payout_paid',
  ]);
  if (financialApprovalOperations.has(operation) &&
      !requireRole(session, 'owner', 'ultra_admin', 'branch_manager')) {
    return res.status(403).json({ ok: false, error: 'Role cannot perform financial approval actions' });
  }

  if (['reschedule_park', 'reschedule_assign', 'reschedule_cancel'].includes(operation) &&
      !requireRole(session, 'owner', 'ultra_admin', 'branch_manager', 'branch_staff')) {
    return res.status(403).json({ ok: false, error: 'Role cannot reschedule bookings' });
  }

  // ── Per-operation auth + input validation (before any DB call) ────

  if (operation === 'accounting_edit') {
    // Owner-only (legacy sessions: Art → owner)
    if (!requireRole(session, 'owner', 'ultra_admin')) {
      return res.status(403).json({ ok: false, error: 'Owner access only.' });
    }
    const { accountingType, reason } = body;
    if (!VALID_ACCOUNTING_TYPES.includes(accountingType))
      return res.status(400).json({ ok: false, error: `Invalid accountingType. Must be one of: ${VALID_ACCOUNTING_TYPES.join(', ')}` });
    if (!reason || typeof reason !== 'string' || !reason.trim())
      return res.status(400).json({ ok: false, error: 'Reason is required' });
  }

  if (operation === 'refund') {
    const { refundAmount: rawAmt, refundMode, refundReason, refundNote = '', incidentType = 'none' } = body;
    const refundAmount = Number(rawAmt);
    if (!Number.isFinite(refundAmount) || refundAmount <= 0)
      return res.status(400).json({ ok: false, error: 'refundAmount must be a positive number' });
    if (!VALID_REFUND_MODES.includes(refundMode))
      return res.status(400).json({ ok: false, error: `Invalid refundMode. Must be one of: ${VALID_REFUND_MODES.join(', ')}` });
    if (!VALID_REFUND_REASONS.includes(refundReason))
      return res.status(400).json({ ok: false, error: `Invalid refundReason. Must be one of: ${VALID_REFUND_REASONS.join(', ')}` });
    if (!VALID_INCIDENT_TYPES.includes(incidentType))
      return res.status(400).json({ ok: false, error: `Invalid incidentType. Must be one of: ${VALID_INCIDENT_TYPES.join(', ')}` });
    if (NOTES_REQUIRED_FOR.has(refundReason) && !String(refundNote).trim())
      return res.status(400).json({ ok: false, error: `refundNote is required for refundReason "${refundReason}"` });
  }

  if (operation === 'delete_booking') {
    // Owner-only: enforce server-side regardless of frontend hiding.
    if (!requireRole(session, 'owner', 'ultra_admin')) {
      return res.status(403).json({ ok: false, error: 'Only the owner can permanently delete bookings.' });
    }
  }

  if (operation === 'mark_paid') {
    const { amount, paymentMethod } = body;
    if (!Number.isFinite(Number(amount)) || Number(amount) <= 0) {
      return res.status(400).json({ ok: false, error: 'Amount must be a positive number' });
    }
    const VALID_MARK_PAID_METHODS = ['cash', 'transfer', 'manual_confirmed', 'other'];
    if (!VALID_MARK_PAID_METHODS.includes(paymentMethod)) {
      return res.status(400).json({ ok: false, error: `Invalid paymentMethod. Must be one of: ${VALID_MARK_PAID_METHODS.join(', ')}` });
    }
  }

  if (operation === 'manual_create' || operation === 'manual_quote') {
    if (!requireRole(session, 'owner', 'ultra_admin', 'branch_manager', 'branch_staff')) {
      return res.status(403).json({ ok:false, error:'Role cannot create manual bookings' });
    }
    return handleManualCreate({ res, adminName, session, body });
  }

  // Acts on a test session, not a booking, so it dispatches before the
  // bookingId gate below.
  if (operation === 'test_session_purge') {
    let purgeDb;
    try { purgeDb = getAdminDb(); }
    catch (e) { console.error('[test_session_purge] DB init:', e.message); return res.status(500).json({ ok: false, error: 'Database not available' }); }
    return handleTestSessionPurge({ res, adminName, session, db: purgeDb, body });
  }

  if (operation === 'calendar_sync_fields' &&
      !requireRole(session, 'owner', 'ultra_admin', 'branch_manager', 'branch_staff')) {
    return res.status(403).json({ ok:false, error:'Role cannot update calendar sync state' });
  }

  // ── bookingId — required for all operations ──────────────────────
  const { bookingId } = body;
  if (!bookingId || typeof bookingId !== 'string' || !bookingId.trim())
    return res.status(400).json({ ok: false, error: 'Missing bookingId' });

  // ── DB init ───────────────────────────────────────────────────────
  let db;
  try { db = getAdminDb(); }
  catch (e) {
    console.error(`[${operation}] DB init:`, e.message);
    return res.status(500).json({ ok: false, error: 'Database not available' });
  }

  // ── Read booking (common to both operations) ──────────────────────
  const bookingRef = db.collection('bookings').doc(bookingId.trim());
  let booking, bookingSnapshot;
  try {
    const snap = await bookingRef.get();
    if (!snap.exists) return res.status(404).json({ ok: false, error: 'Booking not found' });
    booking = snap.data();
    bookingSnapshot = snap;
  } catch (e) {
    console.error(`[${operation}] read booking:`, e.message);
    return res.status(500).json({ ok: false, error: 'Failed to read booking' });
  }

  if (!hasBranchAccess(session, resolveBranchId(booking))) {
    return res.status(403).json({ ok: false, error: 'No access to this branch' });
  }

  // ── Dispatch ──────────────────────────────────────────────────────
  if (operation === 'mark_booking_test') {
    try {
      const result = await markBookingTest(db, { bookingId: bookingRef.id, session, reason: body.reason, bookingSlotIds, passRestoreMutation });
      // External calendar cleanup is retryable and never rolls back the local
      // slot/accounting commit. A repeat call only retries this cleanup.
      let calendarPending = false;
      if (result.calendarEventId) {
        try {
          const removed = Boolean(process.env.GOOGLE_CALENDAR_ID) && await deleteCalendarEvent(result.calendarEventId, 'none');
          calendarPending = !removed;
          await bookingRef.update({ testCalendarCleanup: removed ? 'done' : 'pending', ...(removed ? {
            googleCalendarEventId: null, googleCalendarHtmlLink: null, googleCalendarSyncStatus: 'deleted',
          } : {}) });
        } catch { calendarPending = true; }
      }
      return res.status(200).json({ ok: true, ...result, calendarPending });
    } catch (e) {
      console.error('[mark_booking_test]', e.message);
      return res.status(e.status || 500).json({ ok: false, error: e.message || 'Failed to mark booking as test' });
    }
  }
  if (booking.testConversion) {
    return res.status(409).json({ ok: false, error: 'This booking was closed as a test and cannot be edited' });
  }
  if (operation === 'accounting_edit') {
    return handleAccountingEdit({ req, res, adminName, session, db, booking, bookingSnapshot, bookingRef, bookingId: bookingId.trim(), body });
  }
  if (operation === 'refund') {
    return handleRefund({ req, res, adminName, session, db, booking, bookingSnapshot, bookingRef, bookingId: bookingId.trim(), body });
  }
  if (operation === 'delete_booking') {
    return handleDeleteBooking({ res, adminName, session, db, booking, bookingRef, bookingId: bookingId.trim() });
  }
  if (operation === 'approve_slip') {
    return handleApproveSlip({ res, adminName, session, db, booking, bookingRef, bookingId: bookingId.trim(), body });
  }
  if (operation === 'reject_payment') {
    return handleRejectPayment({ res, adminName, session, db, booking, bookingRef, bookingId: bookingId.trim(), body });
  }
  if (operation === 'reschedule_park') {
    return handleReschedulePark({ res, adminName, session, db, booking, bookingRef, bookingId: bookingId.trim() });
  }
  if (operation === 'reschedule_assign') {
    return handleRescheduleAssign({ res, adminName, session, db, booking, bookingRef, bookingId: bookingId.trim(), body });
  }
  if (operation === 'reschedule_cancel') {
    return handleRescheduleCancel({ res, adminName, session, db, booking, bookingRef, bookingId: bookingId.trim() });
  }
  if (operation === 'assign_coach') {
    return handleAssignCoach({ res, adminName, session, db, booking, bookingSnapshot, bookingRef, bookingId: bookingId.trim(), body });
  }
  if (operation === 'coach_lesson_update') {
    return handleCoachLessonUpdate({ res, adminName, session, db, booking, bookingSnapshot, bookingRef, bookingId: bookingId.trim(), body });
  }
  if (operation === 'coach_payout_paid') {
    return handleCoachPayoutPaid({ res, adminName, session, db, booking, bookingSnapshot, bookingRef, bookingId: bookingId.trim(), body });
  }
  if (operation === 'calendar_sync_fields') {
    return handleCalendarSyncFields({ res, adminName, session, db, booking, bookingSnapshot, bookingRef, bookingId: bookingId.trim(), body });
  }
  return handleMarkPaid({ req, res, adminName, session, db, booking, bookingRef, bookingId: bookingId.trim(), body });
}

const MANUAL_BOOKING_TYPES = new Set(['Manual Single Use','Paid Outside','Pay at Counter','Ultra Pass Manual','Off-Peak Manual']);
const MANUAL_PACKAGE_TYPES = new Set(['Ultra Pass Manual','Off-Peak Manual']);
const MANUAL_DURATIONS = new Set([30, 60]);
const MANUAL_HALF_PRICE = 200;
const manualCode = () => `UTM${Date.now().toString(36).toUpperCase().slice(-6)}${Math.random().toString(36).toUpperCase().slice(2,4)}`;
const manualHalfPriceFrom = pricing => {
  const n = Number(pricing?.halfHourPrice);
  return Number.isInteger(n) && n >= 100 && n <= 1000 ? n : MANUAL_HALF_PRICE;
};
function manualSegmentsOfRange(startTime, durationMinutes) {
  const start = toMin(startTime);
  if (!Number.isFinite(start) || (start % 60 !== 0 && start % 60 !== 30)) return null;
  if (!MANUAL_DURATIONS.has(durationMinutes) || start + durationMinutes > 1440) return null;
  if (durationMinutes === 30) return [{ start: toHHMM(start), span: 30 }];
  if (start % 60 === 0) return [{ start: toHHMM(start), span: 60 }];
  return [
    { start: toHHMM(start), span: 30 },
    { start: toHHMM(start + 30), span: 30 },
  ];
}

async function handleManualCreate({ res, adminName, session, body }) {
  let RESOURCE_ID;
  try { RESOURCE_ID = await validateResourceRequest(getAdminDb(), body); }
  catch (e) { return res.status(e.status || 503).json({ ok: false, error: e.message }); }
  const preview = body.operation === 'manual_quote';
  const name = typeof body.customerName === 'string' ? body.customerName.trim().slice(0,120) : '';
  const phone = typeof body.customerPhone === 'string' ? body.customerPhone.trim().slice(0,40) : '';
  const note = typeof body.customerNote === 'string' ? body.customerNote.trim().slice(0,500) : '';
  const date = typeof body.date === 'string' ? body.date.trim() : '';
  const startTime = typeof body.startTime === 'string' ? body.startTime.trim() : '';
  const bookingType = typeof body.bookingType === 'string' ? body.bookingType : '';
  const durationMinutes = Number(body.durationMinutes ?? 60);
  const segs = manualSegmentsOfRange(startTime, durationMinutes);
  const hasHalf = segs?.some(x => x.span === 30) === true;
  const startMin = toMin(startTime);
  if ((!preview && (!name || !phone)) || !RESCHED_DATE_RE.test(date) || !RESCHED_TIME_RE.test(startTime) || !segs || !MANUAL_BOOKING_TYPES.has(bookingType)) {
    return res.status(400).json({ ok:false, error:'Invalid manual booking fields' });
  }
  // Half cells are daytime-only and no individual half may begin at/after
  // 23:00. This also caps a crossed one-hour booking at 21:30-22:30.
  if (hasHalf && (startMin < 6 * 60 || segs.some(x=>x.span===30&&toMin(x.start)>=23*60))) {
    return res.status(409).json({ ok:false, error:'Half-hour manual bookings are available from 06:00 to 23:00 only' });
  }
  if (session.role === 'branch_staff' && !new Set(['Manual Single Use','Pay at Counter']).has(bookingType)) {
    return res.status(403).json({ ok:false, error:'Branch staff cannot create paid or package bookings' });
  }
  const branchId = DEFAULT_BRANCH_ID;
  if (!hasBranchAccess(session, branchId)) return res.status(403).json({ok:false,error:'No access to this branch'});
  let db;
  try { db=getAdminDb(); } catch(e){ return res.status(500).json({ok:false,error:'Database not available'}); }
  const bookingRef=db.collection('bookings').doc();
  const slotIds=segs.map(x=>reschedSlotId(RESOURCE_ID,date,x.start));
  const slotRefs=slotIds.map(id=>db.collection('booking_slots').doc(id));
  const needCells=[]; for(let m=startMin;m<startMin+durationMinutes;m+=30) needCells.push(m);
  const touchedHours=[...new Set(needCells.map(m=>Math.floor(m/60)))];
  const cellIds=touchedHours.flatMap(h=>[
    reschedSlotId(RESOURCE_ID,date,`${String(h).padStart(2,'0')}:00`),
    reschedSlotId(RESOURCE_ID,date,`${String(h).padStart(2,'0')}:30`),
  ]);
  const cellRefs=cellIds.map(id=>db.collection('booking_slots').doc(id));
  const availRefs=touchedHours.map(h=>db.collection('available_slots').doc(reschedSlotId(RESOURCE_ID,date,`${String(h).padStart(2,'0')}:00`)));
  const code=manualCode();
  const packageMode=MANUAL_PACKAGE_TYPES.has(bookingType);
  let paymentStatus=packageMode?'package':bookingType==='Paid Outside'?'paid':'unpaid';
  let price=0, manualQuote=null, manualPricing=null, manualHoliday=false;
  try {
    if(hasHalf){
      try {
        const featuresSnap=await db.collection('system_settings').doc('features').get();
        if(featuresSnap.exists && featuresSnap.data().enableHalfHourBooking===false) throw new Error('HALF_DISABLED');
      } catch(e) {
        if(e.message==='HALF_DISABLED') throw e;
        console.warn('[manual_create] half-hour feature read failed; using live default:',e.message);
      }
    }
    if(!packageMode){
      const [pricingSnap,holidaySnap]=await Promise.all([
        readPricing(db),
        db.collection('holidays').doc(date).get(),
      ]);
      manualPricing=pricingSnap;manualHoliday=holidaySnap.exists && holidaySnap.data().isHoliday === true;
      manualQuote = courtQuote({ segments: segs, date, startTime, durationMinutes, resourceId: RESOURCE_ID,
        pricing: pricingSnap, isHoliday: holidaySnap.exists && holidaySnap.data().isHoliday === true }).quote;
      price = manualQuote.finalPrice;
    }
    if (!packageMode && price === 0) paymentStatus='package';
    if(preview) return res.status(200).json({ok:true,quote:manualQuote || {finalPrice:0,pricingType:'package'}});
    if(body.expectedPrice !== undefined && Number(body.expectedPrice)!==price) return res.status(409).json({ok:false,code:'PRICE_CHANGED',error:'ราคาเปลี่ยน กรุณาตรวจสอบอีกครั้ง'});
    await db.runTransaction(async t=>{
      const ps=await readPricing(db, t);
      if (resourceError(storeConfig(ps), RESOURCE_ID, startTime, durationMinutes)) throw new Error('SLOT_NOT_OPEN');
      if(!packageMode){
        const hs=await t.get(db.collection('holidays').doc(date));
        if(JSON.stringify(ps)!==JSON.stringify(manualPricing) || (hs.exists&&hs.data().isHoliday===true)!==manualHoliday) throw new Error('PRICE_CHANGED');
      }
      const [cellSnaps,availSnaps]=await Promise.all([
        Promise.all(cellRefs.map(r=>t.get(r))),
        Promise.all(availRefs.map(r=>t.get(r))),
      ]);
      for(const availSnap of availSnaps){
        if(!availSnap.exists||availSnap.data().status!=='open') throw new Error('SLOT_NOT_OPEN');
      }
      cellSnaps.forEach((snap,i)=>{
        if(!snap.exists) return;
        const sd=snap.data();
        const docMin=touchedHours[Math.floor(i/2)]*60+(i%2)*30;
        const docSpan=sd.slotSpanMinutes===30?30:60;
        if(needCells.some(c=>c>=docMin&&c<docMin+docSpan)&&isLiveBookedSlot(sd)) throw new Error('SLOT_TAKEN');
      });
      t.create(bookingRef,{
        bookingCode:code,resourceId:RESOURCE_ID,branchId,bookingSlotIds:slotIds,bookingType,
        lineUserId:'manual',lineDisplayName:'Manual Booking',customerName:name,customerPhone:phone,
        customerPhoneNormalized:String(phone).replace(/\D/g,''),customerNote:note,
        date,startTime,endTime:endAfterMin(startTime,durationMinutes),durationMinutes,durationHours:durationMinutes/60,
        ...(manualQuote ? { pricingSnapshot: financialSnapshot(manualQuote), discountAmount: manualQuote.discountAmount, promoCode: manualQuote.promoCode, priceRuleVersion: manualQuote.priceRuleVersion } : {}),
        price,amount:price,finalPrice:price,originalPrice:manualQuote?.originalPrice ?? price,pricingType:packageMode?'package':hasHalf?'half_hour':'manual',
        bookingStatus:'confirmed',status:'confirmed',paymentStatus,source:'admin_manual',createdBy:adminName,
        ...(paymentStatus==='paid'?{paidAt:FieldValue.serverTimestamp(),paidBy:adminName,...manualPaymentApproval(adminName,FieldValue.serverTimestamp())}:{}),
        ...(!packageMode && price===0 ? {paymentMethod:'promotion'} : {}),
        createdAt:FieldValue.serverTimestamp(),updatedAt:FieldValue.serverTimestamp(),
      });
      slotRefs.forEach((slotRef,i)=>{
        const seg=segs[i];
        t.set(slotRef,{resourceId:RESOURCE_ID,branchId,date,hour:seg.start,slotSpanMinutes:seg.span,bookingStatus:'confirmed',paymentStatus,expiresAt:null});
        t.set(slotClaimRef(db,slotRef.id),{bookingId:bookingRef.id,bookingCode:code,branchId,resourceId:RESOURCE_ID,status:'confirmed',date,hour:seg.start,slotSpanMinutes:seg.span,createdAt:FieldValue.serverTimestamp(),updatedAt:FieldValue.serverTimestamp()});
      });
    });
  } catch(e){
    const map={PRICE_CHANGED:[409,'ราคาเปลี่ยน กรุณาตรวจสอบอีกครั้ง'],SLOT_NOT_OPEN:[409,'Slot is not open'],SLOT_TAKEN:[409,'Slot is already occupied'],HALF_DISABLED:[409,'Half-hour booking is currently disabled']};
    const [status,msg]=map[e.message]||[500,'Failed to create manual booking'];
    if(status===500) console.error('[manual_create]',e.message);
    return res.status(status).json({ok:false,error:msg});
  }
  await writeAuditLog(db,{actor:adminName,actorRole:session.role,branchId,action:'manual_booking_created',targetId:bookingRef.id,after:{bookingCode:code,date,startTime,durationMinutes,bookingType,paymentStatus,price}});
  return res.status(200).json({ok:true,booking:{id:bookingRef.id,bookingCode:code,date,startTime,endTime:endAfterMin(startTime,durationMinutes),durationMinutes,durationHours:durationMinutes/60,bookingSlotIds:slotIds,bookingType,paymentStatus,price}});
}

const CALENDAR_SYNC_STATUSES = new Set([
  'created', 'updated', 'failed', 'update_failed', 'delete_failed',
  'pending_reschedule_removed', 'cancelled',
]);

async function handleCalendarSyncFields({ res, adminName, session, db, booking, bookingSnapshot, bookingRef, bookingId, body }) {
  const branchId = resolveBranchId(booking);
  if (!hasBranchAccess(session, branchId)) {
    return res.status(403).json({ ok:false, error:'No access to this branch' });
  }
  const status = typeof body.googleCalendarSyncStatus === 'string'
    ? body.googleCalendarSyncStatus.trim()
    : '';
  if (!CALENDAR_SYNC_STATUSES.has(status)) {
    return res.status(400).json({ ok:false, error:'Invalid calendar sync status' });
  }
  const nullableString = (value, max) => {
    if (value === null) return null;
    if (typeof value !== 'string') return undefined;
    const trimmed = value.trim();
    return trimmed.length <= max ? trimmed : undefined;
  };
  const hasEventId = Object.prototype.hasOwnProperty.call(body, 'googleCalendarEventId');
  const hasHtmlLink = Object.prototype.hasOwnProperty.call(body, 'googleCalendarHtmlLink');
  const hasSyncError = Object.prototype.hasOwnProperty.call(body, 'googleCalendarSyncError');
  const eventId = nullableString(body.googleCalendarEventId, 512);
  const htmlLink = nullableString(body.googleCalendarHtmlLink, 2048);
  const syncError = nullableString(body.googleCalendarSyncError, 300);
  if ((hasEventId && eventId === undefined) || (hasHtmlLink && htmlLink === undefined) ||
      (hasSyncError && syncError === undefined)) {
    return res.status(400).json({ ok:false, error:'Invalid calendar sync fields' });
  }
  const fields = {
    googleCalendarSyncStatus: status,
    googleCalendarSyncedAt: FieldValue.serverTimestamp(),
    updatedAt: FieldValue.serverTimestamp(),
    ...(hasEventId ? { googleCalendarEventId:eventId } : {}),
    ...(hasHtmlLink ? { googleCalendarHtmlLink:htmlLink } : {}),
    ...(hasSyncError ? { googleCalendarSyncError:syncError } : {}),
  };
  try {
    await bookingRef.update(fields, { lastUpdateTime: bookingSnapshot.updateTime });
    await writeAuditLog(db, {
      actor:adminName, actorRole:session.role, branchId,
      action:'calendar_sync_state_updated', targetId:bookingId,
      after:{ googleCalendarSyncStatus:status, hasEventId:!!eventId, hasError:!!syncError },
    });
    return res.status(200).json({ ok:true });
  } catch (e) {
    console.error('[calendar_sync_fields]', e.message);
    return res.status(500).json({ ok:false, error:'Failed to update calendar sync state' });
  }
}

// ════════════════════════════════════════════════════════════════════
// handleAccountingEdit — Art-only accounting correction
// ════════════════════════════════════════════════════════════════════
async function handleAccountingEdit({ res, adminName, session, db, booking, bookingSnapshot, bookingRef, bookingId, body }) {
  if (isCoachAddonV2Booking(booking)) {
    return res.status(409).json({ ok: false, code: 'COACH_ADDON_V2_FROZEN', error: 'Coach Add-on v2 price and accounting fields are frozen; use its state transition actions' });
  }
  const {
    accountingType,
    bookingStatus:           requestedBookingStatus,
    price:                   rawPrice,
    influencerExpenseAmount: rawInfluencerAmt,
    reason,
  } = body;

  const dur           = calcDurationHours(booking);
  // Pricing v2: when the client omits a value, fall back to what the booking
  // was actually priced at (mornings 330/320, late night 450) before the flat
  // 350 legacy default.
  const storedValue   = [booking.price, booking.basePrice, booking.originalPrice]
                          .map(Number).find(n => Number.isFinite(n) && n > 0) || null;
  const price         = (rawPrice != null) ? Math.max(0, Number(rawPrice)) : (storedValue ?? 350);
  const influencerAmt = (rawInfluencerAmt != null) ? Math.max(1, Number(rawInfluencerAmt))
                                                   : Math.max(1, Math.ceil(storedValue ?? dur * 350));

  // ── Build accounting fields per type ──────────────────────────────
  let accountingFields = {};

  switch (accountingType) {
    case 'normal_paid':
      accountingFields = {
        bookingStatus:            requestedBookingStatus || booking.bookingStatus || 'confirmed',
        status:                   requestedBookingStatus || booking.bookingStatus || 'confirmed',
        paymentStatus:            'paid',
        price,
        packageType:              null,
        packageUsageValuePerHour: null,
        packageUsageValueTotal:   null,
        isInfluencerBooking:      false,
        influencerExpenseAmount:  null,
      };
      break;

    case 'normal_unpaid':
      accountingFields = {
        bookingStatus:            requestedBookingStatus || booking.bookingStatus || 'confirmed',
        status:                   requestedBookingStatus || booking.bookingStatus || 'confirmed',
        paymentStatus:            'unpaid',
        price,
        packageType:              null,
        packageUsageValuePerHour: null,
        packageUsageValueTotal:   null,
        isInfluencerBooking:      false,
        influencerExpenseAmount:  null,
      };
      break;

    case 'pending_review':
      accountingFields = {
        bookingStatus: requestedBookingStatus || booking.bookingStatus || 'confirmed',
        status:        requestedBookingStatus || booking.bookingStatus || 'confirmed',
        paymentStatus: 'pending_review',
      };
      break;

    case 'rejected':
      accountingFields = {
        bookingStatus:           'cancelled',   // always forced for rejected
        status:                  'cancelled',
        paymentStatus:           'rejected',
        isInfluencerBooking:     false,
        influencerExpenseAmount: null,
      };
      break;

    case 'ultra_pass_1':
      accountingFields = {
        bookingStatus:            requestedBookingStatus || booking.bookingStatus || 'confirmed',
        status:                   requestedBookingStatus || booking.bookingStatus || 'confirmed',
        paymentStatus:            'package',
        bookingType:              'Ultra Pass 1',
        // Catalog key, matching what customer_packages stores. Writing the
        // legacy alias here used to desync the booking from its pass and made
        // a later cancellation fail on PASS_RESTORE_MISMATCH.
        packageType:              'ultra_pass_10',
        packageUsageValuePerHour: 310,
        packageUsageValueTotal:   dur * 310,
        price:                    0,
        isInfluencerBooking:      false,
        influencerExpenseAmount:  null,
      };
      break;

    case 'ultra_pass_2':
      accountingFields = {
        bookingStatus:            requestedBookingStatus || booking.bookingStatus || 'confirmed',
        status:                   requestedBookingStatus || booking.bookingStatus || 'confirmed',
        paymentStatus:            'package',
        bookingType:              'Ultra Pass 2',
        packageType:              'ultra_pass_20',
        packageUsageValuePerHour: 295,
        packageUsageValueTotal:   dur * 295,
        price:                    0,
        isInfluencerBooking:      false,
        influencerExpenseAmount:  null,
      };
      break;

    case 'influencer_free':
      accountingFields = {
        bookingStatus:            requestedBookingStatus || booking.bookingStatus || 'confirmed',
        status:                   requestedBookingStatus || booking.bookingStatus || 'confirmed',
        paymentStatus:            'package',
        bookingType:              'Influencer Free',
        packageType:              null,
        packageUsageValuePerHour: null,
        packageUsageValueTotal:   null,
        isInfluencerBooking:      true,
        price:                    0,
        influencerExpenseAmount:  influencerAmt,
      };
      break;
  }

  // ── Influencer expense: create / update / soft-delete ─────────────
  const wasInfluencer   = booking.isInfluencerBooking === true;
  const isNowInfluencer = accountingType === 'influencer_free';
  const existingExpId   = booking.influencerExpenseId || null;

  if (booking.pricingSnapshot && accountingFields.price !== undefined) {
    accountingFields.pricingSnapshot = bookingFinancials({ ...booking, price: accountingFields.price });
    accountingFields.amount = accountingFields.finalPrice = accountingFields.qrAmount = accountingFields.price;
    accountingFields.discountAmount = accountingFields.pricingSnapshot.discountTotal;
    if (accountingFields.paymentStatus === 'paid') {
      accountingFields.paidAt = booking.paidAt || FieldValue.serverTimestamp();
      Object.assign(accountingFields, manualPaymentApproval(adminName, FieldValue.serverTimestamp()));
    }
  }
  const batch = checkedWriteBatch(db, [bookingSnapshot]);
  let expIdUpdate = {};

  if (!isNowInfluencer && wasInfluencer && existingExpId) {
    const expRef = db.collection('finance_expenses').doc(existingExpId);
    batch.update(expRef, {
      deleted:   true,
      deletedAt: FieldValue.serverTimestamp(),
      deletedBy: adminName,
    });
    expIdUpdate = { influencerExpenseId: null };
    console.log(`[acct-edit] soft-deleted influencer expense: ${existingExpId}`);
  } else if (isNowInfluencer) {
    const expNote = [
      `Auto: ${booking.bookingCode || bookingId}`,
      booking.customerName  ? `- ${booking.customerName}`  : '',
      booking.customerPhone ? `(${booking.customerPhone})` : '',
      booking.date          ? `plays ${booking.date}`      : '',
      (booking.startTime && booking.endTime) ? `${booking.startTime}–${booking.endTime}` : '',
    ].filter(Boolean).join(' ').slice(0, 400);

    if (existingExpId) {
      const expRef = db.collection('finance_expenses').doc(existingExpId);
      batch.update(expRef, {
        amount:         influencerAmt,
        note:           expNote,
        updatedByAdmin: adminName,
        updatedAt:      FieldValue.serverTimestamp(),
      });
      console.log(`[acct-edit] updated influencer expense: ${existingExpId}`);
    } else {
      const expRef = db.collection('finance_expenses').doc();
      batch.set(expRef, {
        businessUnit:    'ultra_tennis',
        date:            booking.date || new Date().toISOString().slice(0, 10),
        category:        'Marketing',
        amount:          influencerAmt,
        paymentMethod:   'Other',
        vendor:          'Influencer Free Slot',
        note:            expNote,
        deleted:         false,
        autoCreated:     true,
        sourceType:      'influencer_free_slot',
        sourceBookingId: bookingId,
        addedByAdmin:    adminName,
        createdAt:       FieldValue.serverTimestamp(),
        updatedAt:       FieldValue.serverTimestamp(),
      });
      expIdUpdate = { influencerExpenseId: expRef.id };
      console.log(`[acct-edit] created influencer expense: ${expRef.id}`);
    }
  }

  // ── Update booking document ───────────────────────────────────────
  batch.update(bookingRef, {
    ...accountingFields,
    ...expIdUpdate,
    accountingEditedBy:         adminName,
    accountingEditedAt:         FieldValue.serverTimestamp(),
    accountingEditReason:       String(reason).trim().slice(0, 400),
    previousAccountingSnapshot: snapshotAccountingFields(booking),
    updatedAt:                  FieldValue.serverTimestamp(),
  });

  // Slot decisions are version-checked with the booking at transaction commit.
  try {
    for (const slotId of bookingSlotIds(booking)) {
      const slotRef  = db.collection('booking_slots').doc(slotId);
      const claimRef = slotClaimRef(db, slotId);
      const [slotSnap, claimSnap] = await Promise.all([batch.get(slotRef), batch.get(claimRef)]);
      const slotData = slotSnap.exists ? slotSnap.data() : null;
      const ownsSlot = claimOwnsBooking(claimSnap, slotData, bookingId, booking.bookingCode);
      const resultingStatus = accountingFields.bookingStatus || booking.bookingStatus;
      if ((!ownsSlot || !slotSnap.exists) && ['confirmed','pending_payment','pending_review'].includes(resultingStatus)) {
        return res.status(409).json({ok:false,code:'SLOT_OWNERSHIP_MISMATCH',error:'This booking no longer owns the slot. Refresh before editing.'});
      }
      if (ownsSlot) {
        const cancelled = accountingFields.bookingStatus === 'cancelled';
        if (cancelled) {
          if (slotSnap.exists) batch.delete(slotRef);
          if (claimSnap.exists) batch.delete(claimRef);
        } else {
          if (slotSnap.exists) {
            batch.update(slotRef, {
              paymentStatus: accountingFields.paymentStatus,
              bookingStatus: accountingFields.bookingStatus || booking.bookingStatus,
              updatedAt:     FieldValue.serverTimestamp(),
            });
          }
          setClaimStatus(
            batch, db, slotId, claimSnap, slotData, booking, bookingId,
            accountingFields.paymentStatus === 'pending_review' ? 'pending_review' : 'confirmed',
          );
        }
      }
    }
  } catch (e) {
    console.error('[acct-edit] slot/claim read:', e.message);
    return res.status(500).json({ ok: false, error: 'Failed to verify booking slot ownership' });
  }

  // ── Commit ────────────────────────────────────────────────────────
  try {
    await batch.commit();
  } catch (e) {
    if(e.code==='ADMIN_DATA_CHANGED') return res.status(409).json({ok:false,code:e.code,error:e.message});
    console.error('[acct-edit] batch commit:', e.message);
    return res.status(500).json({ ok: false, error: 'Failed to save accounting changes' });
  }

  console.log(`[acct-edit] OK — booking:${bookingId} type:${accountingType} admin:${adminName}`);
  await writeAuditLog(db, {
    actor: adminName, actorRole: session.role,
    branchId: resolveBranchId(booking),
    action: 'accounting_edit', targetId: bookingId,
    before: snapshotAccountingFields(booking),
    after: { accountingType, paymentStatus: accountingFields.paymentStatus ?? null, bookingStatus: accountingFields.bookingStatus ?? null, price: accountingFields.price ?? null },
    note: String(reason).trim().slice(0, 400),
  });
  return res.status(200).json({ ok: true });
}

// ════════════════════════════════════════════════════════════════════
// handleRefund — any valid admin
// ════════════════════════════════════════════════════════════════════
async function handleRefund({ res, adminName, session, db, booking, bookingSnapshot, bookingRef, bookingId, body }) {
  // Mixed confirmed cancellations need an explicit policy for restoring a
  // consumed package and reversing coach payable.  Until that rule is supplied,
  // fail closed instead of sending a v2 booking through the legacy cash-only
  // refund path and leaving coach claims/accounting inconsistent.
  if (isCoachAddonV2Booking(booking)) {
    return res.status(409).json({ ok: false, code: 'COACH_ADDON_V2_REFUND_POLICY_REQUIRED', error: 'Coach Add-on v2 refund policy is not configured' });
  }
  const {
    refundAmount:  rawAmount,
    refundMode,
    refundReason,
    refundNote   = '',
    incidentType = 'none',
    incidentNote = '',
    releaseSlot  = false,
  } = body;

  const refundAmount  = Number(rawAmount);
  const originalPrice = Number(booking.price) || 0;
  if (booking.pricingSnapshot && refundAmount > originalPrice) return res.status(400).json({ok:false,error:'Refund cannot exceed the booking payment total'});
  const refundStatus  = refundAmount >= originalPrice ? 'refunded' : 'partial_refunded';

  // ── Finance expense note ──────────────────────────────────────────
  const today = bangkokDateISO();
  const expNote = [
    `Auto refund: ${booking.bookingCode || bookingId}`,
    booking.customerName  ? `- ${booking.customerName}`  : '',
    booking.customerPhone ? `(${booking.customerPhone})` : '',
    booking.date          ? `plays ${booking.date}`      : '',
    (booking.startTime && booking.endTime) ? `${booking.startTime}–${booking.endTime}` : '',
    `| Reason: ${refundReason}`,
    incidentType !== 'none' ? `| Incident: ${incidentType}` : '',
    refundNote ? `| Note: ${String(refundNote).slice(0, 120)}` : '',
  ].filter(Boolean).join(' ').slice(0, 400);

  const batch = checkedWriteBatch(db, [bookingSnapshot]);

  // ── Finance expense: create or update (idempotency via refundExpenseId) ──
  const existingExpId = booking.refundExpenseId || null;
  let newExpId = existingExpId;

  if (existingExpId) {
    const expRef = db.collection('finance_expenses').doc(existingExpId);
    batch.update(expRef, {
      amount:         refundAmount,
      date:           today,
      note:           expNote,
      vendor:         String(booking.customerName || '—').slice(0, 200),
      updatedByAdmin: adminName,
      updatedAt:      FieldValue.serverTimestamp(),
      deleted:        false,   // un-delete if previously voided
      deletedAt:      null,
      deletedBy:      null,
    });
    console.log(`[refund] updated expense: ${existingExpId}`);
  } else {
    const expRef = db.collection('finance_expenses').doc();
    newExpId = expRef.id;
    batch.set(expRef, {
      businessUnit:    'ultra_tennis',
      date:            today,
      category:        'Refund',
      amount:          refundAmount,
      paymentMethod:   'Transfer',
      vendor:          String(booking.customerName || '—').slice(0, 200),
      note:            expNote,
      deleted:         false,
      autoCreated:     true,
      sourceType:      'booking_refund',
      sourceBookingId: bookingId,
      addedByAdmin:    adminName,
      createdAt:       FieldValue.serverTimestamp(),
      updatedAt:       FieldValue.serverTimestamp(),
    });
    console.log(`[refund] created expense: ${newExpId}`);
  }

  // ── Update booking (refund fields only — paymentStatus/price unchanged) ──
  const bookingUpdate = {
    refundStatus,
    refundAmount,
    refundMode,
    refundReason,
    refundNote:              String(refundNote   || '').slice(0, 400),
    incidentType,
    incidentNote:            String(incidentNote || '').slice(0, 400),
    refundedBy:              adminName,
    refundedAt:              FieldValue.serverTimestamp(),
    refundExpenseId:         newExpId,
    previousRefundSnapshot:  snapshotRefundFields(booking),
    updatedAt:               FieldValue.serverTimestamp(),
  };

  if (releaseSlot === true) {
    bookingUpdate.bookingStatus = 'cancelled';
    bookingUpdate.cancelledAt   = FieldValue.serverTimestamp();
    bookingUpdate.cancelReason  = `Refund: ${refundReason}`;
  }

  batch.update(bookingRef, bookingUpdate);

  // ── Update booking_slots (only when releasing the slot) — all hours ──
  if (releaseSlot === true) {
    try {
      for (const slotId of bookingSlotIds(booking)) {
        const slotRef  = db.collection('booking_slots').doc(slotId);
        const slotSnap = await batch.get(slotRef);
        if (!slotSnap.exists) continue;   // Admin SDK: .exists is a boolean property, not a method
        const slotData = slotSnap.data();
        const claimRef = slotClaimRef(db, slotId);
        const claimSnap = await batch.get(claimRef);
        const ownsSlot = claimOwnsBooking(claimSnap, slotData, bookingId, booking.bookingCode);
        if (ownsSlot) {
          batch.update(slotRef, {
            bookingStatus: 'cancelled',
            paymentStatus: 'refunded',   // distinct from normal "rejected" cancels
            updatedAt:     FieldValue.serverTimestamp(),
          });
          if (claimSnap.exists) batch.delete(claimRef);
        }
        // NOTE: available_slots intentionally NOT reopened — machine/safety incidents
        // warrant admin review before the slot is offered again (use Slot Manager).
      }
    } catch (e) {
      console.error('[refund] slot read:', e.message);
      return res.status(500).json({ok:false,error:'Failed to verify slot ownership'});
    }

    // Coach lesson (Stage 3): a refund that releases the room also releases
    // the coach hour in the same checked transaction.
    if (booking.serviceType === 'coach_lesson' && booking.coachId && booking.date && booking.startTime) {
      const caRef = db.collection('coach_availability')
        .doc(`${booking.coachId}_${booking.date}_${String(booking.startTime).replace(':', '')}`);
      try {
        const caSnap = await batch.get(caRef);
        if (caSnap.exists) {
          const ca = caSnap.data();
          if (ca.status === 'booked' && ca.bookingId === bookingId) {
            batch.set(caRef, {
              coachId: ca.coachId, branchId: ca.branchId || null,
              date: ca.date, hour: ca.hour, status: 'open',
              updatedAt: FieldValue.serverTimestamp(),
            });
          }
        }
      } catch (e) {
        console.error('[refund] coach availability read:', e.message);
        return res.status(500).json({ok:false,error:'Failed to verify coach ownership'});
      }
    }
  }

  // ── Commit ────────────────────────────────────────────────────────
  try {
    await batch.commit();
  } catch (e) {
    if(e.code==='ADMIN_DATA_CHANGED') return res.status(409).json({ok:false,code:e.code,error:e.message});
    console.error('[refund] batch commit:', e.message);
    return res.status(500).json({ ok: false, error: 'Failed to save refund' });
  }

  console.log(`[refund] OK — booking:${bookingId} amount:${refundAmount} status:${refundStatus} admin:${adminName}`);

  // RB-05: a refunded booking must not stay reachable by its guest link.
  // Non-fatal — the refund itself already committed and must not be undone
  // because a revoke failed.
  await revokeGuestAccess(db, bookingId, 'booking_refunded')
    .catch(e => console.warn('[refund] guest access revoke:', e.message));

  await writeAuditLog(db, {
    actor: adminName, actorRole: session.role,
    branchId: resolveBranchId(booking),
    action: 'refund', targetId: bookingId,
    before: snapshotRefundFields(booking),
    after: { refundStatus, refundAmount, refundReason, releaseSlot: releaseSlot === true },
  });
  return res.status(200).json({ ok: true, refundStatus, refundExpenseId: newExpId });
}

// ════════════════════════════════════════════════════════════════════
// handleMarkPaid — any valid admin, marks unpaid booking as paid
// ════════════════════════════════════════════════════════════════════
async function handleMarkPaid({ res, adminName, session, db, booking, bookingRef, bookingId, body }) {
  const { amount, paymentMethod, paymentNote = '' } = body;

  // Branch access (filter in memory — never where(branchId); legacy → ladprao1).
  if (!hasBranchAccess(session, resolveBranchId(booking))) {
    return res.status(403).json({ ok: false, error: 'No access to this branch' });
  }
  if (booking.bookingStatus === 'cancelled') {
    return res.status(409).json({ ok: false, error: 'Cannot mark a cancelled booking as paid' });
  }
  if (booking.paymentStatus === 'paid') {
    return res.status(409).json({ ok: false, error: 'Booking is already paid' });
  }
  if (booking.paymentStatus !== 'unpaid') {
    return res.status(409).json({ ok: false, error: `Cannot mark paid: current paymentStatus is "${booking.paymentStatus}"` });
  }

  const slotRefs = bookingSlotIds(booking).map(id => db.collection('booking_slots').doc(id));
  if (!slotRefs.length) return res.status(409).json({ ok: false, error: 'Slot does not exist' });
  const voucherRef = voucherRefForBooking(db, booking);

  // Atomic read-check-write: a transaction (not batch) closes the TOCTOU gap
  // between reading slot ownership and committing. All reads precede all writes.
  // Multi-hour: every held slot must exist and belong to this booking.
  try {
    if (isCoachAddonV2Booking(booking)) {
      // Keep cash, entitlement and both resource claims in the v2 transition.
      const result = await confirmCoachAddonV2Payment(db, bookingId, {
        actor: adminName,
        manualPayment: { amount: Number(amount), paymentMethod, paymentNote: String(paymentNote).slice(0, 400) },
      });
      if (!result.ok) throw new Error(result.code);
    } else await db.runTransaction(async (t) => {
      const slotSnaps = await Promise.all(slotRefs.map(r => t.get(r)));
      const claimSnaps = await Promise.all(slotRefs.map(r => t.get(slotClaimRef(db, r.id))));
      for (let i = 0; i < slotSnaps.length; i++) {
        const slotSnap = slotSnaps[i];
        if (!slotSnap.exists) throw new Error('SLOT_MISSING');
        const slotData = slotSnap.data();
        const ownsSlot = claimOwnsBooking(claimSnaps[i], slotData, bookingId, booking.bookingCode);
        if (!ownsSlot) throw new Error('SLOT_CONFLICT');
      }

      const bSnap = await t.get(bookingRef);
      const voucherSnap = voucherRef ? await t.get(voucherRef) : null;
      if (!bSnap.exists) throw new Error('BOOKING_MISSING');
      const bNow = bSnap.data();
      if (bNow.paymentStatus === 'paid') throw new Error('ALREADY_PAID');
      if (bNow.pricingSnapshot && money(amount) !== money(bNow.price)) throw new Error('AMOUNT_MISMATCH');
      if (bNow.paymentStatus !== 'unpaid') throw new Error('BAD_STATE');
      if (bNow.bookingStatus === 'cancelled') throw new Error('CANCELLED');
      redeemReservedVoucher(t, voucherRef, voucherSnap, bNow, bookingId);

      t.update(bookingRef, {
        paymentStatus:   'paid',
        bookingStatus:   'confirmed',
        status:          'confirmed',
        price:           Number(amount),
        paidAt:          FieldValue.serverTimestamp(),
        paidBy:          adminName,
        ...manualPaymentApproval(adminName, FieldValue.serverTimestamp()),
        paymentMethod:   paymentMethod,
        paymentNote:     String(paymentNote).slice(0, 400),
        adminReviewedAt: FieldValue.serverTimestamp(),
        confirmedAt:     FieldValue.serverTimestamp(),
        updatedAt:       FieldValue.serverTimestamp(),
      });
      slotRefs.forEach((r, i) => {
        t.update(r, { paymentStatus: 'paid', bookingStatus: 'confirmed' });
        setClaimStatus(t, db, r.id, claimSnaps[i], slotSnaps[i].data(), booking, bookingId, 'confirmed');
      });
    });
  } catch (e) {
    const map = {
      SLOT_MISSING:    [409, 'Slot does not exist'],
      SLOT_CONFLICT:   [409, 'Conflict: Slot is owned by another booking'],
      BOOKING_MISSING: [404, 'Booking not found'],
      ALREADY_PAID:    [409, 'Booking is already paid'],
      BAD_STATE:       [409, 'Booking is no longer unpaid'],
      CANCELLED:       [409, 'Booking was cancelled'],
      VOUCHER_MISSING: [409, 'Reserved voucher was not found'],
      VOUCHER_CONFLICT:[409, 'Voucher is no longer reserved for this booking'],
      HOLD_EXPIRED:   [409, 'Coach Add-on hold expired before payment confirmation'],
      AMOUNT_MISMATCH:[409, 'Amount must match the booking total; use accounting correction to change it'],
      CLAIM_MISSING:  [409, 'Coach Add-on resource claim is missing'],
      CLAIM_CONFLICT: [409, 'Coach Add-on resource claim belongs to another booking'],
      PACKAGE_MISSING:[409, 'Reserved package is missing'],
      PACKAGE_BALANCE_INVALID: [409, 'Reserved package balance is invalid'],
      PACKAGE_RESERVATION_INVALID: [409, 'Package reservation does not match this booking'],
      NOT_V2:         [409, 'Booking is no longer a Coach Add-on v2 booking'],
    };
    const [code, msg] = map[e.message] || [500, 'Failed to update booking'];
    if (code === 500) console.error('[mark-paid] write:', e.message);
    return res.status(code).json({ ok: false, error: msg });
  }

  console.log(`[mark-paid] id:${bookingId} amount:${amount} method:${paymentMethod} admin:${adminName}`);
  await writeAuditLog(db, {
    actor: adminName, actorRole: session.role,
    branchId: resolveBranchId(booking),
    action: 'mark_paid', targetId: bookingId,
    before: { paymentStatus: booking.paymentStatus, bookingStatus: booking.bookingStatus },
    after: { paymentStatus: 'paid', bookingStatus: 'confirmed', price: Number(amount), paymentMethod },
  });
  return res.status(200).json({ ok: true });
}

// ════════════════════════════════════════════════════════════════════
// handleApproveSlip — any valid admin, approves a slip / confirms payment.
// Source paymentStatus: "pending_review" (normal slip approve) or "unpaid"
// (Confirm Paid No-Slip). Price is NOT changed — keeps booking.price.
// Calendar + customer notification stay client-side (fire-and-forget after ok).
// Legal transition: paymentStatus {pending_review,unpaid}→paid, bookingStatus→confirmed.
// ════════════════════════════════════════════════════════════════════
async function handleApproveSlip({ res, adminName, session, db, booking, bookingRef, bookingId, body }) {
  const withoutSlip = body.withoutSlip === true;

  if (!hasBranchAccess(session, resolveBranchId(booking))) {
    return res.status(403).json({ ok: false, error: 'No access to this branch' });
  }
  if (isCoachAddonV2Booking(booking)) {
    try {
      const result = await confirmCoachAddonV2Payment(db, bookingId, { actor: adminName, withoutSlip });
      if (result?.ok !== true || result.confirmed !== true) {
        if (result?.code === 'HOLD_EXPIRED') {
          return res.status(409).json({ ok: false, code: 'HOLD_EXPIRED', error: 'Hold หมดอายุก่อนส่งสลิป ระบบคืนคอร์ท โค้ช และแพ็คเกจแล้ว' });
        }
        throw new Error(result?.code || 'CONFIRMATION_FAILED');
      }
      await writeAuditLog(db, {
        actor: adminName, actorRole: session.role, branchId: resolveBranchId(booking),
        action: 'coach_addon_v2_payment_confirmed', targetId: bookingId,
        before: { bookingState: booking.bookingState, cashState: booking.cashState, packageUsageState: booking.packageUsageState },
        after: { bookingState: 'confirmed', cashState: 'paid', packageUsageState: booking.packageUsageState === 'reserved' ? 'consumed' : booking.packageUsageState },
      });
      return res.status(200).json({ ok: true, replayed: result.replayed === true, booking: {
        id: bookingId, bookingCode: booking.bookingCode, lineUserId: booking.lineUserId ?? null,
        date: booking.date, startTime: booking.startTime, endTime: booking.endTime,
        googleCalendarEventId: booking.googleCalendarEventId ?? null,
      } });
    } catch (e) {
      const map = {
        BAD_STATE: [409, 'Booking is not awaiting Coach Add-on payment'],
        CLAIM_MISSING: [409, 'Coach Add-on resource claim is missing'],
        CLAIM_CONFLICT: [409, 'Coach Add-on resource claim belongs to another booking'],
        SLOT_MISSING: [409, 'Court slot is missing'],
        PACKAGE_MISSING: [409, 'Reserved package is missing'],
        PACKAGE_BALANCE_INVALID: [409, 'Reserved package balance is invalid'],
        PACKAGE_RESERVATION_INVALID: [409, 'Package reservation does not match this booking'],
        BOOKING_MISSING: [404, 'Booking not found'],
        NOT_V2: [409, 'Booking is no longer a Coach Add-on v2 booking'],
      };
      const [status, message] = map[e.message] || [500, 'Failed to approve Coach Add-on booking'];
      if (status === 500) console.error('[approve coach addon v2]', e.message);
      return res.status(status).json({ ok: false, error: message });
    }
  }
  // Pre-transaction guards (Admin SDK bypasses rules → validate transition here).
  if (booking.bookingStatus === 'cancelled') {
    return res.status(409).json({ ok: false, error: 'Cannot approve a cancelled booking' });
  }
  if (booking.paymentStatus === 'paid') {
    return res.status(409).json({ ok: false, error: 'Booking is already paid' });
  }
  if (!['pending_review', 'unpaid'].includes(booking.paymentStatus)) {
    return res.status(409).json({ ok: false, error: `Cannot approve: current paymentStatus is "${booking.paymentStatus}"` });
  }

  const slotRefs = bookingSlotIds(booking).map(id => db.collection('booking_slots').doc(id));
  if (!slotRefs.length) return res.status(409).json({ ok: false, error: 'Slot does not exist' });
  const voucherRef = voucherRefForBooking(db, booking);

  try {
    await db.runTransaction(async (t) => {
      const slotSnaps = await Promise.all(slotRefs.map(r => t.get(r)));
      const claimSnaps = await Promise.all(slotRefs.map(r => t.get(slotClaimRef(db, r.id))));
      for (let i = 0; i < slotSnaps.length; i++) {
        const slotSnap = slotSnaps[i];
        if (!slotSnap.exists) throw new Error('SLOT_MISSING');
        const slotData = slotSnap.data();
        const ownsSlot = claimOwnsBooking(claimSnaps[i], slotData, bookingId, booking.bookingCode);
        if (!ownsSlot) throw new Error('SLOT_CONFLICT');
      }

      const bSnap = await t.get(bookingRef);
      const voucherSnap = voucherRef ? await t.get(voucherRef) : null;
      if (!bSnap.exists) throw new Error('BOOKING_MISSING');
      const bNow = bSnap.data();
      if (bNow.paymentStatus === 'paid') throw new Error('ALREADY_PAID');
      if (bNow.bookingStatus === 'cancelled') throw new Error('CANCELLED');
      if (!['pending_review', 'unpaid'].includes(bNow.paymentStatus)) throw new Error('BAD_STATE');
      redeemReservedVoucher(t, voucherRef, voucherSnap, bNow, bookingId);

      const update = {
        paymentStatus:   'paid',
        bookingStatus:   'confirmed',
        status:          'confirmed',
        paidBy:          adminName,
        ...manualPaymentApproval(adminName, FieldValue.serverTimestamp()),
        paidAt:          FieldValue.serverTimestamp(),
        confirmedAt:     FieldValue.serverTimestamp(),
        adminReviewedAt: FieldValue.serverTimestamp(),
        updatedAt:       FieldValue.serverTimestamp(),
      };
      if (withoutSlip) {
        update.confirmedByAdmin     = true;
        update.confirmedWithoutSlip = true;
        update.paymentNote          = 'Admin confirmed payment without slip';
      }
      t.update(bookingRef, update);
      slotRefs.forEach((r, i) => {
        t.update(r, { paymentStatus: 'paid', bookingStatus: 'confirmed' });
        setClaimStatus(t, db, r.id, claimSnaps[i], slotSnaps[i].data(), booking, bookingId, 'confirmed');
      });
    });
  } catch (e) {
    const map = {
      SLOT_MISSING:    [409, 'Slot does not exist'],
      SLOT_CONFLICT:   [409, 'Conflict: Slot is owned by another booking'],
      BOOKING_MISSING: [404, 'Booking not found'],
      ALREADY_PAID:    [409, 'Booking is already paid'],
      CANCELLED:       [409, 'Booking was cancelled'],
      BAD_STATE:       [409, 'Booking is no longer awaiting payment'],
      VOUCHER_MISSING: [409, 'Reserved voucher was not found'],
      VOUCHER_CONFLICT:[409, 'Voucher is no longer reserved for this booking'],
    };
    const [code, msg] = map[e.message] || [500, 'Failed to approve booking'];
    if (code === 500) console.error('[approve_slip] write:', e.message);
    return res.status(code).json({ ok: false, error: msg });
  }

  console.log(`[approve_slip] id:${bookingId} from:${booking.paymentStatus} withoutSlip:${withoutSlip} admin:${adminName}`);
  await writeAuditLog(db, {
    actor: adminName, actorRole: session.role,
    branchId: resolveBranchId(booking),
    action: 'approve_slip', targetId: bookingId,
    before: { paymentStatus: booking.paymentStatus, bookingStatus: booking.bookingStatus },
    after:  { paymentStatus: 'paid', bookingStatus: 'confirmed', withoutSlip },
  });
  return res.status(200).json({
    ok: true,
    booking: {
      id:                    bookingId,
      bookingCode:           booking.bookingCode,
      lineUserId:            booking.lineUserId ?? null,
      date:                  booking.date,
      startTime:             booking.startTime,
      endTime:               booking.endTime,
      googleCalendarEventId: booking.googleCalendarEventId ?? null,
    },
  });
}

// ════════════════════════════════════════════════════════════════════
// handleRejectPayment — any valid admin, rejects a slip / cancels an unpaid
// booking and releases its slot. Paid bookings are blocked (use refund).
// Legal transition: paymentStatus {pending_review,unpaid}→rejected, bookingStatus→cancelled.
// ════════════════════════════════════════════════════════════════════
async function handleCancelPackageBooking({ res, adminName, session, db, booking, bookingRef, bookingId, body }) {
  const packageId = String(booking.packageId || booking.usedPackageId || '').trim();
  const serverPass = booking.createdVia === 'server_pass';
  const serverVoucher = booking.createdVia === 'server_voucher';
  if (serverPass && !packageId) {
    return res.status(409).json({ ok: false, error: 'Cannot cancel pass booking: package reference is missing' });
  }

  const slotRefs = bookingSlotIds(booking).map(id => db.collection('booking_slots').doc(id));
  const claimRefs = slotRefs.map(r => slotClaimRef(db, r.id));
  const pkgRef = packageId ? db.collection('customer_packages').doc(packageId) : null;
  const voucherRef = serverVoucher ? voucherRefForBooking(db, booking) : null;
  if (serverVoucher && !voucherRef) {
    return res.status(409).json({ ok: false, error: 'Cannot cancel voucher booking: voucher reference is missing' });
  }
  const logRef = pkgRef ? db.collection('customer_package_logs').doc() : null;
  const reason = (typeof body.reason === 'string' && body.reason.trim())
    ? body.reason.trim().slice(0, 400)
    : 'Package booking cancelled by admin';

  let restored = null;
  let voucherRestored = false;
  try {
    await db.runTransaction(async (t) => {
      const reads = await Promise.all([
        t.get(bookingRef),
        ...slotRefs.map(r => t.get(r)),
        ...claimRefs.map(r => t.get(r)),
        ...(pkgRef ? [t.get(pkgRef)] : []),
        ...(voucherRef ? [t.get(voucherRef)] : []),
      ]);
      const bSnap = reads[0];
      if (!bSnap.exists) throw new Error('BOOKING_MISSING');
      const bNow = bSnap.data();
      if (bNow.bookingStatus === 'cancelled') throw new Error('ALREADY_CANCELLED');
      if (bNow.paymentStatus !== 'package') throw new Error('BAD_STATE');

      const slotSnaps = reads.slice(1, 1 + slotRefs.length);
      const claimSnaps = reads.slice(1 + slotRefs.length, 1 + slotRefs.length + claimRefs.length);
      const optionalStart = 1 + slotRefs.length + claimRefs.length;
      const pkgSnap = pkgRef ? reads[optionalStart] : null;
      const voucherSnap = voucherRef ? reads[optionalStart + (pkgRef ? 1 : 0)] : null;

      if (pkgRef) {
        if (!pkgSnap.exists) throw new Error('PASS_MISSING');
        const pkg = pkgSnap.data();
        if (!hasBranchAccess(session, resolveBranchId(pkg))) throw new Error('NO_BRANCH');
        if (pkg.lineUserId && bNow.lineUserId && pkg.lineUserId !== bNow.lineUserId) throw new Error('PASS_RESTORE_MISMATCH');
        restored = passRestoreMutation(pkg, bNow);
      }
      if (voucherRef) {
        if (!voucherSnap?.exists) throw new Error('VOUCHER_MISSING');
        const voucher = voucherSnap.data();
        if (voucher.state !== 'redeemed' || voucher.redeemedBookingId !== bookingId) throw new Error('VOUCHER_CONFLICT');
        const released = releaseVoucherUpdate(voucher, {
          bookingId, reason: 'admin_cancel_free_voucher',
          timestamp: FieldValue.serverTimestamp(), countRestore: true,
        });
        voucherRestored = released.restored;
        t.update(voucherRef, released.update);
      }

      slotSnaps.forEach((slotSnap, i) => {
        if (!slotSnap.exists) return;
        const sd = slotSnap.data();
        const owns = claimOwnsBooking(claimSnaps[i], sd, bookingId, bNow.bookingCode);
        // A released pre-fix ghost has no claim and a terminal status; it is
        // safe to remove. Never delete a live slot without positive ownership.
        if (!owns && isLiveBookedSlot(sd)) throw new Error('SLOT_OWNERSHIP_MISMATCH');
        if (owns || !claimSnaps[i]?.exists) t.delete(slotRefs[i]);
        if (owns && claimSnaps[i]?.exists) t.delete(claimRefs[i]);
      });

      if (pkgRef && restored) {
        t.update(pkgRef, restored.update);
        t.set(logRef, {
          packageId, lineUserId: bNow.lineUserId || '',
          customerName: bNow.customerName || '', customerPhone: bNow.customerPhone || '',
          packageType: restored.type, packageName: bNow.packageName || '',
          action: 'restore_minutes',
          oldRemainingMinutes: restored.oldRemaining,
          newRemainingMinutes: restored.oldRemaining === null ? null : restored.oldRemaining + restored.used,
          deltaMinutes: restored.used,
          reason: `cancelled booking ${bNow.bookingCode || bookingId}`,
          bookingId, source: 'cancel_package_booking', adminName,
          createdAt: FieldValue.serverTimestamp(),
        });
      }

      t.update(bookingRef, {
        bookingStatus: 'cancelled', status: 'cancelled',
        cancelReason: reason, cancelledBy: adminName,
        cancelledAt: FieldValue.serverTimestamp(), updatedAt: FieldValue.serverTimestamp(),
        ...(restored ? {
          packageMinutesRestored: restored.used,
          packageRestoredAt: FieldValue.serverTimestamp(),
          packageRestoredBy: adminName,
        } : {}),
        ...(voucherRef ? {
          voucherRestored, voucherRestoredAt: voucherRestored ? FieldValue.serverTimestamp() : null,
        } : {}),
      });
    });
  } catch (e) {
    const map = {
      BOOKING_MISSING: [404, 'Booking not found'],
      ALREADY_CANCELLED: [409, 'Booking is already cancelled'],
      BAD_STATE: [409, 'Booking is no longer a package booking'],
      PASS_MISSING: [409, 'Cannot cancel pass booking: package was not found'],
      PASS_RESTORE_INVALID: [409, 'Cannot safely restore pass balance'],
      PASS_RESTORE_MISMATCH: [409, 'Cannot safely restore pass balance: package ownership mismatch'],
      PASS_RESTORE_UNSUPPORTED: [409, 'Cannot safely restore this package type'],
      SLOT_OWNERSHIP_MISMATCH: [409, 'Cannot safely release slot: ownership changed'],
      NO_BRANCH: [403, 'No access to this package branch'],
      VOUCHER_MISSING: [409, 'Cannot cancel voucher booking: voucher was not found'],
      VOUCHER_CONFLICT: [409, 'Cannot safely restore voucher: voucher belongs to another booking'],
    };
    const [code, msg] = map[e.message] || [500, 'Failed to cancel package booking'];
    if (code === 500) console.error('[cancel_package_booking] tx:', e.message);
    return res.status(code).json({ ok: false, error: msg });
  }

  await writeAuditLog(db, {
    actor: adminName, actorRole: session.role, branchId: resolveBranchId(booking),
    action: 'cancel_package_booking', targetId: bookingId,
    before: { paymentStatus: booking.paymentStatus, bookingStatus: booking.bookingStatus },
    after: { paymentStatus: 'package', bookingStatus: 'cancelled', restoredMinutes: restored?.used || 0, voucherRestored },
    note: reason,
  });
  return res.status(200).json({
    ok: true,
    booking: {
      id: bookingId, bookingCode: booking.bookingCode, lineUserId: booking.lineUserId ?? null,
      date: booking.date, startTime: booking.startTime, endTime: booking.endTime,
      cancelReason: reason, restoredMinutes: restored?.used || 0, voucherRestored,
    },
  });
}

async function handleRejectPayment({ res, adminName, session, db, booking, bookingRef, bookingId, body }) {
  if (!hasBranchAccess(session, resolveBranchId(booking))) {
    return res.status(403).json({ ok: false, error: 'No access to this branch' });
  }
  if (isCoachAddonV2Booking(booking)) {
    try {
      const result = await releaseCoachAddonV2Hold(db, bookingId, {
        reason: (typeof body.reason === 'string' && body.reason.trim()) ? body.reason.trim().slice(0, 400) : 'Coach Add-on booking cancelled by admin',
        actor: adminName, requireExpired: false, terminalState: 'cancelled',
      });
      return res.status(200).json({ ok: true, replayed: result.replayed === true, booking: {
        id: bookingId, bookingCode: booking.bookingCode, date: booking.date,
        startTime: booking.startTime, endTime: booking.endTime,
      } });
    } catch (e) {
      if (e.message === 'NOT_HELD') return res.status(409).json({ ok: false, error: 'Confirmed Coach Add-on requires the refund flow' });
      console.error('[cancel coach addon v2]', e.message);
      return res.status(500).json({ ok: false, error: 'Failed to cancel Coach Add-on booking' });
    }
  }
  if (booking.bookingStatus === 'cancelled') {
    return res.status(409).json({ ok: false, error: 'Booking is already cancelled' });
  }
  if (booking.paymentStatus === 'package') {
    return handleCancelPackageBooking({ res, adminName, session, db, booking, bookingRef, bookingId, body });
  }
  if (!['pending_review', 'unpaid'].includes(booking.paymentStatus)) {
    return res.status(409).json({ ok: false, error: `Cannot reject: paymentStatus is "${booking.paymentStatus}" (use refund for paid bookings)` });
  }

  const reason = (typeof body.reason === 'string' && body.reason.trim())
    ? body.reason.trim().slice(0, 400)
    : 'Slip rejected or payment not received';

  const slotRefs = bookingSlotIds(booking).map(id => db.collection('booking_slots').doc(id));
  // Coach lesson (Stage 3): admin reject must release the coach hour too.
  const coachAvailRef = (booking.serviceType === 'coach_lesson' && booking.coachId && booking.date && booking.startTime)
    ? db.collection('coach_availability').doc(`${booking.coachId}_${booking.date}_${String(booking.startTime).replace(':', '')}`)
    : null;
  const voucherRef = voucherRefForBooking(db, booking);

  try {
    await db.runTransaction(async (t) => {
      const bSnap = await t.get(bookingRef);
      if (!bSnap.exists) throw new Error('BOOKING_MISSING');
      const bNow = bSnap.data();
      if (bNow.bookingStatus === 'cancelled') throw new Error('ALREADY_CANCELLED');
      if (bNow.paymentStatus === 'paid') throw new Error('ALREADY_PAID');

      const slotSnaps = await Promise.all(slotRefs.map(r => t.get(r)));
      const claimSnaps = await Promise.all(slotRefs.map(r => t.get(slotClaimRef(db, r.id))));
      const caSnap = coachAvailRef ? await t.get(coachAvailRef) : null;
      const voucherSnap = voucherRef ? await t.get(voucherRef) : null;

      if (voucherRef) {
        if (!voucherSnap?.exists) throw new Error('VOUCHER_MISSING');
        const voucher = voucherSnap.data();
        if (voucher.state !== 'reserved' || voucher.reservedBookingId !== bookingId) throw new Error('VOUCHER_CONFLICT');
        const released = releaseVoucherUpdate(voucher, {
          bookingId, reason: 'admin_reject_payment',
          timestamp: FieldValue.serverTimestamp(), countRestore: false,
        });
        t.update(voucherRef, released.update);
      }

      t.update(bookingRef, {
        bookingStatus: 'cancelled',
        status:        'cancelled',
        paymentStatus: 'rejected',
        cancelReason:  reason,
        cancelledBy:   adminName,
        cancelledAt:   FieldValue.serverTimestamp(),
        updatedAt:     FieldValue.serverTimestamp(),
      });
      slotSnaps.forEach((slotSnap, i) => {
        if (!slotSnap.exists) return;
        const slotData = slotSnap.data();
        const ownsSlot = claimOwnsBooking(claimSnaps[i], slotData, bookingId, booking.bookingCode);
        if (ownsSlot) {
          t.update(slotRefs[i], { bookingStatus: 'cancelled', paymentStatus: 'rejected' });
          if (claimSnaps[i]?.exists) t.delete(slotClaimRef(db, slotRefs[i].id));
        }
      });
      // Reopen the coach hour only when this booking still owns the lock.
      if (caSnap && caSnap.exists) {
        const ca = caSnap.data();
        if (ca.status === 'booked' && ca.bookingId === bookingId) {
          t.set(coachAvailRef, {
            coachId: ca.coachId, branchId: ca.branchId || null,
            date: ca.date, hour: ca.hour, status: 'open',
            updatedAt: FieldValue.serverTimestamp(),
          });
        }
      }
    });
  } catch (e) {
    const map = {
      BOOKING_MISSING:   [404, 'Booking not found'],
      ALREADY_CANCELLED: [409, 'Booking is already cancelled'],
      ALREADY_PAID:      [409, 'Booking is already paid (use refund)'],
      VOUCHER_MISSING:   [409, 'Reserved voucher was not found'],
      VOUCHER_CONFLICT:  [409, 'Voucher is no longer reserved for this booking'],
    };
    const [code, msg] = map[e.message] || [500, 'Failed to reject booking'];
    if (code === 500) console.error('[reject_payment] write:', e.message);
    return res.status(code).json({ ok: false, error: msg });
  }

  console.log(`[reject_payment] id:${bookingId} from:${booking.paymentStatus} admin:${adminName}`);
  await writeAuditLog(db, {
    actor: adminName, actorRole: session.role,
    branchId: resolveBranchId(booking),
    action: 'reject_payment', targetId: bookingId,
    before: { paymentStatus: booking.paymentStatus, bookingStatus: booking.bookingStatus },
    after:  { paymentStatus: 'rejected', bookingStatus: 'cancelled' },
  });
  return res.status(200).json({
    ok: true,
    booking: {
      id:           bookingId,
      bookingCode:  booking.bookingCode,
      lineUserId:   booking.lineUserId ?? null,
      date:         booking.date,
      startTime:    booking.startTime,
      endTime:      booking.endTime,
      cancelReason: reason,
    },
  });
}

// ════════════════════════════════════════════════════════════════════
// handleDeleteBooking — owner-only permanent delete
// (moved verbatim from the former /api/admin-delete-booking route)
// ════════════════════════════════════════════════════════════════════
// What is deleted:
//   1. Google Calendar event (if googleCalendarEventId is set on the booking)
//   2. booking_slots/{resourceId}_{date}_{startTime} — only if it belongs to this booking
//   3. bookings/{bookingId}
// What is NOT deleted: customer profile, customer_packages,
// notification_logs, unrelated bookings/slots, available_slots.
// Use case: test data cleanup / mistaken booking records.
// ════════════════════════════════════════════════════════════════════
// handleTestSessionPurge — End Test & Purge (owner-only)
// ════════════════════════════════════════════════════════════════════
// Undoes a test session: restores what its bookings consumed, deletes the
// records it owns, and puts the reserved slots back the way they were.
//
// Three properties this has to hold, in order of how badly each one bites:
//
//   Ownership. A record is in scope only when it NAMES this session. The
//     isTest flag alone never authorises a delete, so a stray flag on a real
//     booking cannot widen a purge into live data. Slots, claims, vouchers and
//     registry entries are each re-checked against the booking that claims
//     them before anything is removed.
//
//   Idempotency by check-then-act. Every step reads current state and decides,
//     rather than trusting a record of what a previous run did. Re-running a
//     half-finished purge is therefore a no-op over the parts that completed.
//     Nothing here depends on a cursor being accurate.
//
//   Honest completion. A session becomes 'purged' only when the manifest has
//     no unresolved entry. Anything skipped or failed leaves it as
//     'purged_with_warnings' or 'purge_failed' — both re-runnable, neither
//     claiming the data is gone.
//
// Order is load-bearing. Package minutes and vouchers are restored BEFORE the
// booking is deleted, because the booking is what says how much to give back.
// available_slots are restored only AFTER every booking on them is gone, or
// the purge would put an occupied slot back on public sale.
//
// Not in scope, by decision: notification_logs are kept as the test audit —
// nothing reads that collection for business reporting — and registered_users
// are never touched, since Test Mode creates none and a dedicated tester
// identity is used instead.

const PURGE_RESOLVED = new Set(['deleted', 'restored', 'already_clean', 'not_present', 'no_action']);

// What stops a session being called 'purged'. A booking whose package or
// voucher could not be given back is never deleted, so it stays in the
// manifest as a failure rather than disappearing with the debt unpaid.
function manifestUnresolved(manifest) {
  return [...manifest.bookings, ...manifest.slots, ...manifest.slipRegistry]
    .filter(entry => !PURGE_RESOLVED.has(entry.status));
}

function purgeFinalState(manifest) {
  const unresolved = manifestUnresolved(manifest);
  if (unresolved.some(e => e.status === 'failed')) return 'purge_failed';
  if (unresolved.length) return 'purged_with_warnings';
  return 'purged';
}

// One booking, one transaction: restore, then delete what belongs to it.
async function purgeOneBooking({ db, session, testSessionId, bookingId }) {
  const bookingRef = db.collection('bookings').doc(bookingId);
  const preSnap = await bookingRef.get();
  if (!preSnap.exists) return { id: bookingId, status: 'not_present' };

  const pre = preSnap.data();
  // Ownership gate #1, before anything external happens.
  if (!belongsToTestSession(pre, testSessionId)) {
    return { id: bookingId, bookingCode: pre.bookingCode || null, status: 'skipped_ownership', reason: 'Booking does not name this test session' };
  }

  // A test booking should never have reached the calendar — /api/gcal
  // suppresses it — but if one did, it has to go before the record that
  // remembers its id does, or the event is orphaned with nothing pointing at it.
  if (pre.googleCalendarEventId) {
    const calOk = await deleteCalendarEvent(pre.googleCalendarEventId);
    if (!calOk) {
      return { id: bookingId, bookingCode: pre.bookingCode || null, status: 'failed', reason: 'Calendar event could not be deleted' };
    }
  }

  const slotRefs = bookingSlotIds(pre).map(id => db.collection('booking_slots').doc(id));
  const claimRefs = slotRefs.map(r => slotClaimRef(db, r.id));
  const packageId = String(pre.packageId || pre.usedPackageId || '').trim();
  const pkgRef = packageId ? db.collection('customer_packages').doc(packageId) : null;
  const logRef = pkgRef ? db.collection('customer_package_logs').doc() : null;
  const voucherRef = voucherRefForBooking(db, pre);

  const outcome = { id: bookingId, bookingCode: pre.bookingCode || null, packageRestored: false, voucherRestored: false };

  try {
    await db.runTransaction(async (t) => {
      const reads = await Promise.all([
        t.get(bookingRef),
        ...slotRefs.map(r => t.get(r)),
        ...claimRefs.map(r => t.get(r)),
        ...(pkgRef ? [t.get(pkgRef)] : []),
        ...(voucherRef ? [t.get(voucherRef)] : []),
      ]);
      const bSnap = reads[0];
      if (!bSnap.exists) return; // a concurrent run already removed it
      const bNow = bSnap.data();
      // Ownership gate #2, inside the transaction: the booking could have been
      // rewritten between the read above and here.
      if (!belongsToTestSession(bNow, testSessionId)) throw new Error('OWNERSHIP_CHANGED');

      const slotSnaps = reads.slice(1, 1 + slotRefs.length);
      const claimSnaps = reads.slice(1 + slotRefs.length, 1 + slotRefs.length + claimRefs.length);
      const optionalStart = 1 + slotRefs.length + claimRefs.length;
      const pkgSnap = pkgRef ? reads[optionalStart] : null;
      const voucherSnap = voucherRef ? reads[optionalStart + (pkgRef ? 1 : 0)] : null;

      // ── Package minutes ──────────────────────────────────────────
      // packageRestoredAt is the idempotency marker, and it is written in this
      // same transaction as the balance change so the two cannot diverge.
      if (pkgRef && bNow.paymentStatus === 'package' && !bNow.packageRestoredAt) {
        if (!pkgSnap?.exists) throw new Error('PASS_MISSING');
        const pkg = pkgSnap.data();
        if (pkg.lineUserId && bNow.lineUserId && pkg.lineUserId !== bNow.lineUserId) throw new Error('PASS_RESTORE_MISMATCH');
        const restored = passRestoreMutation(pkg, bNow);
        if (restored) {
          t.update(pkgRef, restored.update);
          t.set(logRef, {
            packageId, lineUserId: bNow.lineUserId || '',
            customerName: bNow.customerName || '', customerPhone: bNow.customerPhone || '',
            packageType: restored.type, packageName: bNow.packageName || '',
            action: 'restore_minutes', oldRemainingMinutes: restored.oldRemaining,
            newRemainingMinutes: restored.oldRemaining === null ? null : restored.oldRemaining + restored.used,
            deltaMinutes: restored.used,
            reason: `test session purge ${testSessionId} (${bNow.bookingCode || bookingId})`,
            isTest: true, testSessionId,
            createdAt: FieldValue.serverTimestamp(),
          });
          outcome.packageRestored = true;
        }
      }

      // ── Voucher ──────────────────────────────────────────────────
      // ── Voucher ──────────────────────────────────────────────────
      // delete_booking never restored vouchers at all; a purge must, or a test
      // would consume a real code for good. Not a cancellation either:
      // revertTestVoucherRedemption inverts exactly the mutation the booking
      // made, carries its own marker for idempotency, and never reads or
      // writes the cancellation quota.
      // A failure here throws, so the booking and its slot claims survive and
      // a rerun starts from the same source data — deleting the booking would
      // destroy the only record of what still needs giving back.
      if (voucherRef) {
        if (!voucherSnap?.exists) throw new Error('VOUCHER_MISSING');
        const reverted = revertTestVoucherRedemption(voucherSnap.data(), {
          booking: bNow, bookingId, bookingCode: bNow.bookingCode,
          testSessionId, timestamp: FieldValue.serverTimestamp(),
        });
        if (!reverted.ok) throw new Error(`VOUCHER_REVERT_${reverted.reason}`);
        if (reverted.update) t.update(voucherRef, reverted.update);
        outcome.voucherRestored = !reverted.alreadyReverted;
      } else if (bNow.voucherCode) {
        // The booking used a voucher this purge has no way to revert — a
        // legacy redemption that voucherRefForBooking does not resolve. Fixing
        // that belongs to the legacy voucher path, not here; what matters now
        // is not deleting the booking and quietly keeping the use.
        throw new Error('VOUCHER_REVERT_unsupported_legacy_lifecycle');
      }

      // ── Slots and claims ─────────────────────────────────────────
      slotSnaps.forEach((slotSnap, i) => {
        if (!slotSnap.exists) return;
        const sd = slotSnap.data();
        const owns = claimOwnsBooking(claimSnaps[i], sd, bookingId, bNow.bookingCode);
        // Someone else's live booking on this slot is not ours to remove.
        if (!owns && isLiveBookedSlot(sd)) throw new Error('SLOT_OWNERSHIP_MISMATCH');
        if (owns || !claimSnaps[i]?.exists) t.delete(slotRefs[i]);
        if (owns && claimSnaps[i]?.exists) t.delete(claimRefs[i]);
      });

      t.delete(bookingRef);
    });
  } catch (e) {
    return { ...outcome, status: 'failed', reason: e.message };
  }

  return { ...outcome, status: 'deleted' };
}

// Put available_slots back exactly as start found them. Runs only once every
// booking is gone, so nothing is being resold out from under a live record.
async function restoreReservedSlots({ db, testSessionId, slotRestore }) {
  const results = [];
  for (const previous of slotRestore) {
    const ref = db.collection('available_slots').doc(previous.id);
    try {
      const status = await db.runTransaction(async (t) => {
        const snap = await t.get(ref);
        if (!snap.exists) {
          // Nothing to restore to. If the slot never existed before the test
          // either, that is the correct end state.
          if (!previous.existed) return 'already_clean';
          t.set(ref, {
            resourceId: previous.id.split('_')[0], date: previous.id.split('_')[1] || null,
            status: previous.status ?? 'open',
            openedAt: previous.openedAt ?? null, openedBy: previous.openedBy ?? null,
            closedAt: previous.closedAt ?? null, closedBy: previous.closedBy ?? null,
            restoredFromTestAt: FieldValue.serverTimestamp(),
          }, { merge: true });
          return 'restored';
        }
        const data = snap.data();
        // Ownership: only a slot still held by THIS session may be rewritten.
        // If it is open again, a previous run already restored it; if another
        // session or an admin holds it, leave it alone and say so.
        if (data.status !== 'test_reserved') return 'already_clean';
        if (String(data.testSessionId || '') !== testSessionId) return 'skipped_ownership';
        if (isLiveBookedSlot(data)) return 'skipped_live_booking';

        if (!previous.existed) {
          t.delete(ref);
          return 'deleted';
        }
        t.set(ref, {
          status: previous.status ?? 'open',
          openedAt: previous.openedAt ?? null, openedBy: previous.openedBy ?? null,
          closedAt: previous.closedAt ?? null, closedBy: previous.closedBy ?? null,
          testSessionId: FieldValue.delete(),
          testReservedAt: FieldValue.delete(),
          testReservedBy: FieldValue.delete(),
          restoredFromTestAt: FieldValue.serverTimestamp(),
        }, { merge: true });
        return 'restored';
      });
      results.push({ id: previous.id, status });
    } catch (e) {
      results.push({ id: previous.id, status: 'failed', reason: e.message });
    }
  }
  return results;
}

// Defensive only. /api/slip-verify refuses test bookings outright, so a test
// should never have seeded slip_registry. If one did, the entry has to go or a
// real slip with that hash is permanently marked as already used — and the
// registry is shared with pass purchases, so the damage would not stay local.
// An entry pointing anywhere other than this session's bookings is left alone.
async function purgeSlipRegistry({ db, testSessionId, bookingIds }) {
  if (!bookingIds.length) return [];
  const results = [];
  for (const bookingId of bookingIds) {
    let snap;
    try {
      snap = await db.collection('slip_registry').where('bookingId', '==', bookingId).limit(5).get();
    } catch (e) {
      results.push({ id: bookingId, status: 'failed', reason: `registry lookup failed: ${e.message}` });
      continue;
    }
    if (snap.empty) { results.push({ id: bookingId, status: 'not_present' }); continue; }
    for (const doc of snap.docs) {
      try {
        await db.runTransaction(async (t) => {
          const fresh = await t.get(doc.ref);
          if (!fresh.exists) return;
          if (String(fresh.data().bookingId || '') !== bookingId) throw new Error('REGISTRY_OWNERSHIP_CHANGED');
          t.delete(doc.ref);
        });
        results.push({ id: doc.id, status: 'deleted', testSessionId });
      } catch (e) {
        results.push({ id: doc.id, status: 'failed', reason: e.message });
      }
    }
  }
  return results;
}

async function handleTestSessionPurge({ res, adminName, session, db, body }) {
  if (!requireRole(session, 'owner')) {
    return res.status(403).json({ ok: false, error: 'Only the owner can purge a test session' });
  }
  const testSessionId = typeof body.testSessionId === 'string' ? body.testSessionId.trim() : '';
  if (!testSessionId) return res.status(400).json({ ok: false, error: 'testSessionId is required' });

  const sessionRef = db.collection('test_sessions').doc(testSessionId);
  const sessionSnap = await sessionRef.get();
  if (!sessionSnap.exists) return res.status(404).json({ ok: false, error: 'Test session not found' });
  const sessionData = sessionSnap.data();

  // An active session can still be creating bookings. Ending it first is what
  // makes the set of records to purge stop moving.
  if (sessionData.status === 'active') {
    return res.status(409).json({ ok: false, code: 'SESSION_ACTIVE', error: 'End the test session before purging it' });
  }
  if (sessionData.status === 'purged') {
    return res.status(200).json({ ok: true, testSessionId, status: 'purged', alreadyPurged: true, manifest: sessionData.purgeManifest ?? null });
  }

  await sessionRef.update({ status: 'purging', purgeStartedAt: FieldValue.serverTimestamp(), purgeStartedBy: adminName });

  // Every booking that names this session — the flag alone is never the query.
  let bookingIds = [];
  try {
    const snap = await db.collection('bookings').where('testSessionId', '==', testSessionId).get();
    bookingIds = snap.docs.map(d => d.id);
  } catch (e) {
    console.error('[test_session_purge] booking query:', e.message);
    await sessionRef.update({ status: 'purge_failed', purgeError: `booking query failed: ${e.message}` });
    return res.status(500).json({ ok: false, status: 'purge_failed', error: 'Could not list the session bookings' });
  }

  const manifest = { bookings: [], slots: [], slipRegistry: [], startedAt: new Date().toISOString() };

  for (const bookingId of bookingIds) {
    manifest.bookings.push(await purgeOneBooking({ db, session, testSessionId, bookingId }));
  }

  manifest.slipRegistry = await purgeSlipRegistry({ db, testSessionId, bookingIds });

  // Slots come last, and only if every booking is actually gone. Restoring a
  // slot that still carries a booking would offer an occupied hour for sale.
  const bookingsCleared = manifest.bookings.every(b => PURGE_RESOLVED.has(b.status));
  if (bookingsCleared) {
    manifest.slots = await restoreReservedSlots({
      db, testSessionId, slotRestore: Array.isArray(sessionData.slotRestore) ? sessionData.slotRestore : [],
    });
  } else {
    manifest.slots = (Array.isArray(sessionData.slotRestore) ? sessionData.slotRestore : []).map(p => ({
      id: p.id, status: 'blocked', reason: 'Bookings on this session are not fully purged yet',
    }));
  }

  const status = purgeFinalState(manifest);
  const unresolved = manifestUnresolved(manifest);
  manifest.finishedAt = new Date().toISOString();
  manifest.unresolvedCount = unresolved.length;

  await sessionRef.update({
    status,
    purgeManifest: manifest,
    purgedAt: FieldValue.serverTimestamp(),
    purgedBy: adminName,
    ...(status === 'purged' ? { purgeError: null } : {}),
  });

  await writeAuditLog(db, {
    actor: adminName, actorRole: session.role, branchId: resolveBranchId(sessionData),
    action: 'test_session_purge', targetId: testSessionId,
    after: {
      status,
      bookings: manifest.bookings.length,
      slots: manifest.slots.length,
      slipRegistry: manifest.slipRegistry.length,
      unresolved: unresolved.length,
    },
  });

  console.log(`[test_session_purge] ${testSessionId} → ${status} (${unresolved.length} unresolved)`);
  return res.status(status === 'purge_failed' ? 500 : 200).json({
    ok: status !== 'purge_failed',
    testSessionId,
    status,
    rerunnable: status !== 'purged',
    unresolved,
    manifest,
  });
}

async function handleDeleteBooking({ res, adminName, session, db, booking, bookingRef, bookingId }) {
  if (isCoachAddonV2Booking(booking) && !['cancelled', 'expired'].includes(booking.bookingState)) {
    return res.status(409).json({ ok: false, code: 'COACH_ADDON_V2_ACTIVE', error: 'Cancel the Coach Add-on v2 booking before deleting it' });
  }
  const { date, startTime, bookingCode, googleCalendarEventId } = booking;
  console.log(`[delete-booking] START atomic admin:${adminName} id:${bookingId} code:${bookingCode}`);

  if (googleCalendarEventId) {
    const calOk = await deleteCalendarEvent(googleCalendarEventId);
    if (!calOk) {
      return res.status(200).json({ ok: false, error: 'Calendar delete failed. Booking was not deleted. Please retry.' });
    }
  }

  const slotRefs = bookingSlotIds(booking).map(id => db.collection('booking_slots').doc(id));
  const claimRefs = slotRefs.map(r => slotClaimRef(db, r.id));
  const packageId = String(booking.packageId || booking.usedPackageId || '').trim();
  const mayRestorePass = booking.paymentStatus === 'package' &&
    booking.bookingStatus !== 'cancelled' && !booking.packageRestoredAt &&
    (booking.createdVia === 'server_pass' || (packageId && Number(booking.packageMinutesUsed) > 0));
  if (booking.createdVia === 'server_pass' && mayRestorePass && !packageId) {
    return res.status(409).json({ ok: false, error: 'Cannot delete pass booking: package reference is missing' });
  }
  const pkgRef = mayRestorePass && packageId ? db.collection('customer_packages').doc(packageId) : null;
  const logRef = pkgRef ? db.collection('customer_package_logs').doc() : null;
  let restored = null;

  try {
    await db.runTransaction(async (t) => {
      const reads = await Promise.all([
        t.get(bookingRef),
        ...slotRefs.map(r => t.get(r)),
        ...claimRefs.map(r => t.get(r)),
        ...(pkgRef ? [t.get(pkgRef)] : []),
      ]);
      const bSnap = reads[0];
      if (!bSnap.exists) throw new Error('BOOKING_MISSING');
      const bNow = bSnap.data();
      const slotSnaps = reads.slice(1, 1 + slotRefs.length);
      const claimSnaps = reads.slice(1 + slotRefs.length, 1 + slotRefs.length + claimRefs.length);
      const pkgSnap = pkgRef ? reads[reads.length - 1] : null;

      if (pkgRef && bNow.bookingStatus !== 'cancelled' && !bNow.packageRestoredAt) {
        if (!pkgSnap.exists) throw new Error('PASS_MISSING');
        const pkg = pkgSnap.data();
        if (!hasBranchAccess(session, resolveBranchId(pkg))) throw new Error('NO_BRANCH');
        if (pkg.lineUserId && bNow.lineUserId && pkg.lineUserId !== bNow.lineUserId) throw new Error('PASS_RESTORE_MISMATCH');
        restored = passRestoreMutation(pkg, bNow);
      }

      slotSnaps.forEach((slotSnap, i) => {
        if (!slotSnap.exists) return;
        const sd = slotSnap.data();
        const owns = claimOwnsBooking(claimSnaps[i], sd, bookingId, bNow.bookingCode);
        if (!owns && isLiveBookedSlot(sd)) throw new Error('SLOT_OWNERSHIP_MISMATCH');
        // Released pre-fix package ghosts have no claim and a terminal status.
        if (owns || !claimSnaps[i]?.exists) t.delete(slotRefs[i]);
        if (owns && claimSnaps[i]?.exists) t.delete(claimRefs[i]);
      });

      if (pkgRef && restored) {
        t.update(pkgRef, restored.update);
        t.set(logRef, {
          packageId, lineUserId: bNow.lineUserId || '',
          customerName: bNow.customerName || '', customerPhone: bNow.customerPhone || '',
          packageType: restored.type, packageName: bNow.packageName || '',
          action: 'restore_minutes', oldRemainingMinutes: restored.oldRemaining,
          newRemainingMinutes: restored.oldRemaining === null ? null : restored.oldRemaining + restored.used,
          deltaMinutes: restored.used, reason: `deleted booking ${bNow.bookingCode || bookingId}`,
          bookingId, source: 'delete_booking', adminName,
          createdAt: FieldValue.serverTimestamp(),
        });
      }
      t.delete(bookingRef);
    });
  } catch (e) {
    const map = {
      BOOKING_MISSING: [404, 'Booking not found'],
      PASS_MISSING: [409, 'Cannot delete pass booking: package was not found'],
      PASS_RESTORE_INVALID: [409, 'Cannot safely restore pass balance'],
      PASS_RESTORE_MISMATCH: [409, 'Cannot safely restore pass balance: package ownership mismatch'],
      PASS_RESTORE_UNSUPPORTED: [409, 'Cannot safely restore this package type'],
      SLOT_OWNERSHIP_MISMATCH: [409, 'Cannot safely delete booking: slot ownership changed'],
      NO_BRANCH: [403, 'No access to this package branch'],
    };
    const [code, msg] = map[e.message] || [500, 'Failed to delete booking record'];
    if (code === 500) console.error('[delete-booking] transaction:', e.message);
    return res.status(code).json({ ok: false, error: msg });
  }

  await writeAuditLog(db, {
    actor: adminName, actorRole: session.role, branchId: resolveBranchId(booking),
    action: 'delete_booking', targetId: bookingId,
    before: { bookingCode, date, startTime, bookingStatus: booking.bookingStatus, paymentStatus: booking.paymentStatus },
    after: { restoredMinutes: restored?.used || 0 },
  });
  return res.status(200).json({ ok: true, restoredMinutes: restored?.used || 0 });
}

// ════════════════════════════════════════════════════════════════════
// handleReschedulePark — confirmed → rescheduled + pendingReschedule flag.
// Releases the original slot; assigns no new slot yet. Calendar delete +
// admin notification stay client-side (fire-and-forget after ok).
// ════════════════════════════════════════════════════════════════════
async function handleReschedulePark({ res, adminName, session, db, booking, bookingRef, bookingId }) {
  if (isCoachAddonV2Booking(booking)) {
    return res.status(409).json({ ok: false, code: 'COACH_ADDON_V2_RESCHEDULE_UNSUPPORTED', error: 'Coach Add-on v2 reschedule requires a coach-aware claim transition' });
  }
  if (!hasBranchAccess(session, resolveBranchId(booking))) {
    return res.status(403).json({ ok: false, error: 'No access to this branch' });
  }
  if (booking.bookingStatus === 'cancelled') {
    return res.status(409).json({ ok: false, error: 'Cannot reschedule a cancelled booking' });
  }
  if (isEventPassBooking(booking)) {
    return res.status(409).json({ ok: false, error: 'Event Pass bookings cannot be rescheduled' });
  }
  if (isPendingRescheduleBooking(booking)) {
    return res.status(409).json({ ok: false, error: 'Booking is already pending reschedule' });
  }
  if (!booking.date || !booking.startTime) {
    return res.status(400).json({ ok: false, error: 'Booking date/time is missing' });
  }

  // A second park starts from the currently assigned slot, not the first
  // historical time preserved by an earlier reschedule.
  const fromDate  = booking.date;
  const fromStart = booking.startTime;
  const fromEnd   = booking.endTime;

  const oldSlotIds = bookingSlotIds(booking);
  const oldSlotRefs = oldSlotIds.map(id => db.collection('booking_slots').doc(id));

  try {
    await db.runTransaction(async (t) => {
      const slotSnaps = await Promise.all(oldSlotRefs.map(r => t.get(r)));
      const claimSnaps = await Promise.all(oldSlotRefs.map(r => t.get(slotClaimRef(db, r.id))));
      const bSnap = await t.get(bookingRef);
      if (!bSnap.exists) throw new Error('BOOKING_MISSING');
      const bNow = bSnap.data();
      if (bNow.bookingStatus === 'cancelled') throw new Error('CANCELLED');
      if (isEventPassBooking(bNow)) throw new Error('EVENT_PASS_NO_RESCHEDULE');
      if (isPendingRescheduleBooking(bNow)) throw new Error('ALREADY_PENDING');
      if (bNow.date !== booking.date || bNow.startTime !== booking.startTime || bNow.endTime !== booking.endTime || bNow.resourceId !== booking.resourceId) throw new Error('STALE_BOOKING');

      t.update(bookingRef, {
        bookingStatus:                  'rescheduled',
        pendingReschedule:              true,
        pendingRescheduleStatus:        'pending',
        pendingRescheduleAt:            FieldValue.serverTimestamp(),
        pendingRescheduleBy:            adminName,
        pendingRescheduleFromDate:      fromDate,
        pendingRescheduleFromStartTime: fromStart,
        pendingRescheduleFromEndTime:   fromEnd,
        // A pending booking owns no active room slots. Keep the released IDs
        // separately for audit/recovery, otherwise Daily View can associate a
        // newly-created booking in the same hour with this former customer.
        pendingRescheduleFromSlotIds:   oldSlotIds,
        bookingSlotIds:                 [],
        updatedAt:                      FieldValue.serverTimestamp(),
      });
      slotSnaps.forEach((slotSnap, i) => {
        if (!slotSnap.exists) return;
        const sd = slotSnap.data();
        if (claimOwnsBooking(claimSnaps[i], sd, bookingId, booking.bookingCode)) {
          // A released slot is availability state, not history. Delete the
          // public doc with its private claim so package payment metadata can
          // never keep the old hour occupied.
          t.delete(oldSlotRefs[i]);
          if (claimSnaps[i]?.exists) t.delete(slotClaimRef(db, oldSlotRefs[i].id));
        }
      });
    });
  } catch (e) {
    const map = {
      BOOKING_MISSING: [404, 'Booking not found'],
      CANCELLED:       [409, 'Cannot reschedule a cancelled booking'],
      EVENT_PASS_NO_RESCHEDULE: [409, 'Event Pass bookings cannot be rescheduled'],
      ALREADY_PENDING: [409, 'Booking is already pending reschedule'],
      STALE_BOOKING: [409, 'รายการนี้ถูกเปลี่ยนแล้ว กรุณาโหลดใหม่ก่อนเลื่อน'],
    };
    const [code, msg] = map[e.message] || [500, 'Failed to move to pending reschedule'];
    if (code === 500) console.error('[reschedule_park] tx:', e.message);
    return res.status(code).json({ ok: false, error: msg });
  }

  await writeAuditLog(db, {
    actor: adminName, actorRole: session.role, branchId: resolveBranchId(booking),
    action: 'reschedule_park', targetId: bookingId,
    before: { resourceId: booking.resourceId || RESOURCE_ID, bookingStatus: booking.bookingStatus, date: booking.date, startTime: booking.startTime },
    after:  { bookingStatus: 'rescheduled', pendingRescheduleStatus: 'pending' },
  });

  return res.status(200).json({
    ok: true,
    booking: {
      id: bookingId, bookingCode: booking.bookingCode, lineUserId: booking.lineUserId ?? null,
      customerName: booking.customerName ?? '', customerPhone: booking.customerPhone ?? '',
      paymentStatus: booking.paymentStatus, bookingType: booking.bookingType ?? null,
      googleCalendarEventId: booking.googleCalendarEventId ?? null,
      previousDate: fromDate, previousStartTime: fromStart, previousEndTime: fromEnd,
    },
  });
}

// ════════════════════════════════════════════════════════════════════
// handleRescheduleAssign — assign a new date/time (first-time reschedule of a
// confirmed booking, OR assigning a pending-reschedule booking). The slot grab
// is atomic; the new booking_slot lock is ALWAYS written as "confirmed" so the
// customer UI reliably blocks it (it only blocks confirmed / unexpired pending).
// Customer + admin notifications and Calendar sync stay client-side.
// ════════════════════════════════════════════════════════════════════
export async function handleRescheduleAssign({ res, adminName, session, db, booking, bookingRef, bookingId, body, customerUid = null }) {
  if (isCoachAddonV2Booking(booking)) {
    return res.status(409).json({ ok: false, code: 'COACH_ADDON_V2_RESCHEDULE_UNSUPPORTED', error: 'Coach Add-on v2 reschedule requires a coach-aware claim transition' });
  }
  if (customerUid ? pendingRestriction(booking, customerUid) : !hasBranchAccess(session, resolveBranchId(booking))) {
    return res.status(403).json({ ok: false, error: 'No access to this branch' });
  }
  if (booking.bookingStatus === 'cancelled') {
    return res.status(409).json({ ok: false, error: 'Cannot reschedule a cancelled booking' });
  }
  if (isEventPassBooking(booking)) {
    return res.status(409).json({ ok: false, error: 'Event Pass bookings cannot be rescheduled' });
  }
  const { newDate, newStartTime } = body;
  if (typeof newDate !== 'string' || !RESCHED_DATE_RE.test(newDate)) {
    return res.status(400).json({ ok: false, error: 'newDate must be YYYY-MM-DD' });
  }
  if (typeof newStartTime !== 'string' || !RESCHED_TIME_RE.test(newStartTime)) {
    return res.status(400).json({ ok: false, error: 'newStartTime must be HH:mm' });
  }

  const totalDurMin = bookingDurationMin(booking);
  const requestedAssign = body.assignDurationMinutes === undefined || body.assignDurationMinutes === null || body.assignDurationMinutes === ''
    ? totalDurMin
    : Number(body.assignDurationMinutes);
  if (!Number.isInteger(requestedAssign) || requestedAssign < 30 || requestedAssign > totalDurMin || requestedAssign % 30 !== 0) {
    return res.status(400).json({ ok: false, error: `assignDurationMinutes must be 30-${totalDurMin} in steps of 30` });
  }
  const partialRequested = requestedAssign < totalDurMin;
  if (partialRequested && !isPendingRescheduleBooking(booking)) {
    return res.status(409).json({ ok: false, error: 'Partial assignment is allowed only for a pending-reschedule booking' });
  }
  if (partialRequested && (booking.refundStatus || Number(booking.refundAmount) > 0 || Number(booking.refundedAmount) > 0)) {
    return res.status(409).json({ ok: false, error: 'Cannot split a booking that already has a refund' });
  }

  const durMin   = requestedAssign;
  const newSegs  = booking.source === 'admin_manual'
    ? manualSegmentsOfRange(newStartTime, durMin)
    : segmentsOfRange(newStartTime, durMin);
  if (!newSegs) {
    return res.status(400).json({ ok: false, error: `New time cannot fit ${durMin} minutes before midnight (whole hours start at :00)` });
  }
  const newEndTime  = endAfterMin(newStartTime, durMin);
  let resourceId;
  try { resourceId = await validateResourceRequest(db, {resourceId:body.newResourceId || booking.resourceId || RESOURCE_ID,startTime:newStartTime,durationMinutes:durMin}); }
  catch(e){return res.status(e.status || 503).json({ok:false,error:e.message});}
  const oldSlotIds  = isPendingRescheduleBooking(booking) ? [] : bookingSlotIds(booking);
  const newSlotIds  = newSegs.map(x => reschedSlotId(resourceId, newDate, x.start));

  // Cell-level conflict model (Phase B): read BOTH 30-min cell docs of every
  // touched clock hour on the target date, plus the hourly available_slots doc.
  const startMinNew = toMin(newStartTime);
  const needCells   = []; for (let m = startMinNew; m < startMinNew + durMin; m += 30) needCells.push(m);
  const touchedHours = [...new Set(needCells.map(m => Math.floor(m / 60)))];
  const cellIds   = touchedHours.flatMap(H => [
    reschedSlotId(resourceId, newDate, `${String(H).padStart(2, '0')}:00`),
    reschedSlotId(resourceId, newDate, `${String(H).padStart(2, '0')}:30`),
  ]);
  const cellRefs    = cellIds.map(id => db.collection('booking_slots').doc(id));
  const avRefs      = touchedHours.map(H => db.collection('available_slots').doc(reschedSlotId(resourceId, newDate, `${String(H).padStart(2, '0')}:00`)));
  const newSlotRefs = newSlotIds.map(id => db.collection('booking_slots').doc(id));
  const oldSlotRefs = oldSlotIds.map(id => db.collection('booking_slots').doc(id));
  const remainderRef = partialRequested ? db.collection('bookings').doc() : null;
  const remainderCode = partialRequested
    ? `${booking.bookingCode || bookingId}-R${Math.random().toString(36).slice(2,5).toUpperCase()}`
    : null;

  let meta;
  try {
    meta = await db.runTransaction(async (t) => {
      const settings = await readStore(db, t);
      if (resourceError(settings, resourceId, newStartTime, durMin)) throw new Error('SLOT_NOT_OPEN');

      const [avSnaps, cellSnaps, oldSnaps, bSnap] = await Promise.all([
        Promise.all(avRefs.map(r => t.get(r))),
        Promise.all(cellRefs.map(r => t.get(r))),
        Promise.all(oldSlotRefs.map(r => t.get(r))),
        t.get(bookingRef),
      ]);
      const cellClaimSnaps = await Promise.all(cellIds.map(id => t.get(slotClaimRef(db, id))));
      const oldClaimSnaps = await Promise.all(oldSlotIds.map(id => t.get(slotClaimRef(db, id))));
      if (!bSnap.exists) throw new Error('BOOKING_MISSING');
      const bNow = bSnap.data();
      if (bNow.bookingStatus === 'cancelled') throw new Error('CANCELLED');
      if (isEventPassBooking(bNow)) throw new Error('EVENT_PASS_NO_RESCHEDULE');
      // Competing customer/admin assignments must not leave two sets of slots
      // owned by a single booking. Reject a stale source before any writes.
      for (const key of ['bookingStatus', 'pendingReschedule', 'date', 'startTime', 'endTime', 'resourceId', 'durationMinutes', 'paymentStatus', 'price']) {
        if (JSON.stringify(bNow[key] ?? null) !== JSON.stringify(booking[key] ?? null)) throw new Error('STALE_BOOKING');
      }
      if (customerUid) {
        const policy = await readPendingPolicy(db, { ...bNow, id: bookingId }, newDate, t);
        const issue = pendingTargetError(bNow, customerUid, newDate, newStartTime, requestedAssign, policy);
        if (issue) throw Object.assign(new Error(issue), { customerPolicy: true });
        if (resourceId !== (bNow.resourceId || RESOURCE_ID)) throw Object.assign(new Error('กรุณาใช้คอร์ตเดิมของรายการนี้'), { customerPolicy: true });
      } else if (bNow.paymentStatus === 'package' && (bNow.packageType || bNow.usedPackageType) === FINAL_ROOM_PASS.packageType) {
        const packageId = bNow.usedPackageId || bNow.packageId;
        const pkgSnap = packageId ? await t.get(db.collection('customer_packages').doc(packageId)) : null;
        if (!pkgSnap?.exists || !finalRoomPassCoversBooking(pkgSnap.data(), newDate, newStartTime, requestedAssign)) {
          throw new Error('FINAL_PASS_OUTSIDE_VALIDITY');
        }
      }
      const currentTotalDur = bookingDurationMin(bNow);
      if (currentTotalDur !== totalDurMin) throw new Error('STALE_DURATION');
      const partial = requestedAssign < currentTotalDur;
      if (partial) {
        const receiptLock = await t.get(db.collection('finance_document_counters').doc(`active_receipt_booking_${encodeURIComponent(bookingId)}`));
        if (receiptLock.exists) throw new Error('RECEIPT_EXISTS');
      }
      if (partial && !isPendingRescheduleBooking(bNow)) throw new Error('PARTIAL_REQUIRES_PENDING');
      if (partial && (bNow.refundStatus || Number(bNow.refundAmount) > 0 || Number(bNow.refundedAmount) > 0)) throw new Error('ALREADY_REFUNDED');
      for (const avSnap of avSnaps) {
        if (!avSnap.exists || avSnap.data().status !== 'open') throw new Error('SLOT_NOT_OPEN');
        if (customerUid && (avSnap.data().testSessionId || avSnap.data().isTest)) throw new Error('SLOT_NOT_OPEN');
      }
      cellSnaps.forEach((snap, i) => {
        if (!snap.exists) return;
        // A doc this booking already owns (same-date overlap moves) is fine.
        if (oldSlotIds.includes(cellIds[i])) return;
        const nd = snap.data();
        const ownsNew = claimOwnsBooking(cellClaimSnaps[i], nd, bookingId, booking.bookingCode);
        if (ownsNew || !isLiveBookedSlot(nd)) return;
        const docMin  = touchedHours[Math.floor(i / 2)] * 60 + (i % 2) * 30;
        const docSpan = nd.slotSpanMinutes === 30 ? 30 : 60;   // legacy docs = full hour
        if (needCells.some(c => c >= docMin && c < docMin + docSpan)) throw new Error('SLOT_TAKEN');
      });

      const wasPending = isPendingRescheduleBooking(bNow);
      const occupiedStatus = bNow.paymentStatus === 'pending_review' ? 'pending_review' : 'confirmed';
      const nextStatus = wasPending ? occupiedStatus : bNow.bookingStatus;
      // QC: the slot lock must ALWAYS be "confirmed" regardless of the booking's
      // own flow status, or the customer UI would treat the slot as free.
      const slotNextStatus = occupiedStatus;
      const splitValues = partial ? proportionalBookingSplit(bNow, requestedAssign, currentTotalDur) : null;

      const update = {
        resourceId, date: newDate, startTime: newStartTime, endTime: newEndTime,
        durationMinutes: requestedAssign, durationHours: requestedAssign / 60,
        bookingSlotIds: newSlotIds,
        bookingStatus: nextStatus,
        previousDate:      booking.pendingRescheduleFromDate      || booking.previousDate      || booking.date,
        previousStartTime: booking.pendingRescheduleFromStartTime || booking.previousStartTime || booking.startTime,
        previousEndTime:   booking.pendingRescheduleFromEndTime   || booking.previousEndTime   || booking.endTime,
        rescheduledAt: FieldValue.serverTimestamp(),
        updatedAt:     FieldValue.serverTimestamp(),
        ...(splitValues ? splitValues.assigned : {}),
        ...(customerUid ? { rescheduledBy: 'customer', customerRescheduledAt: FieldValue.serverTimestamp(), googleCalendarSyncStatus: 'customer_reschedule_pending' } : {}),
      };
      if (partial) {
        update.splitFromDurationMinutes = currentTotalDur;
        update.splitAssignedDurationMinutes = requestedAssign;
        update.splitRemainderBookingId = remainderRef.id;
        update.splitRemainderBookingCode = remainderCode;
        if (Object.prototype.hasOwnProperty.call(bNow, 'priceBreakdown')) update.priceBreakdown = FieldValue.delete();
      }
      if (wasPending) {
        update.pendingReschedule = false;
        update.pendingRescheduleStatus = 'assigned';
        update.assignedFromPendingRescheduleAt = FieldValue.serverTimestamp();
      }
      t.update(bookingRef, update);

      if (partial) {
        const remainderMinutes = currentTotalDur - requestedAssign;
        const originalDate = bNow.pendingRescheduleFromDate || bNow.previousDate || bNow.date;
        const originalStart = bNow.pendingRescheduleFromStartTime || bNow.previousStartTime || bNow.startTime;
        const originalEnd = bNow.pendingRescheduleFromEndTime || bNow.previousEndTime || bNow.endTime;
        const remainderStart = endAfterMin(originalStart, requestedAssign);
        const remainderRecord = {
          ...bNow,
          ...splitValues.remainder,
          bookingCode: remainderCode,
          date: originalDate,
          startTime: remainderStart,
          endTime: originalEnd,
          durationMinutes: remainderMinutes,
          durationHours: remainderMinutes / 60,
          bookingStatus: 'rescheduled',
          status: 'rescheduled',
          pendingReschedule: true,
          pendingRescheduleStatus: 'pending',
          pendingRescheduleAt: FieldValue.serverTimestamp(),
          pendingRescheduleBy: adminName,
          pendingRescheduleFromDate: originalDate,
          pendingRescheduleFromStartTime: remainderStart,
          pendingRescheduleFromEndTime: originalEnd,
          pendingRescheduleFromSlotIds: [],
          bookingSlotIds: [],
          previousDate: originalDate,
          previousStartTime: remainderStart,
          previousEndTime: originalEnd,
          splitFromBookingId: bookingId,
          splitRootBookingId: bNow.splitRootBookingId || bookingId,
          splitAssignedBookingId: bookingId,
          splitFromDurationMinutes: currentTotalDur,
          splitRemainderDurationMinutes: remainderMinutes,
          googleCalendarEventId: null,
          googleCalendarHtmlLink: null,
          googleCalendarSyncStatus: 'pending_reschedule_split',
          originalCreatedAt: bNow.originalCreatedAt || bNow.createdAt || null,
          createdAt: FieldValue.serverTimestamp(),
          updatedAt: FieldValue.serverTimestamp(),
        };
        delete remainderRecord.priceBreakdown;
        delete remainderRecord.refundExpenseId;
        t.create(remainderRef, remainderRecord);
      }

      // Release every old slot that is not reused by the new range.
      oldSnaps.forEach((oldSnap, i) => {
        if (!oldSnap.exists || newSlotIds.includes(oldSlotIds[i])) return;
        const sd = oldSnap.data();
        if (claimOwnsBooking(oldClaimSnaps[i], sd, bookingId, booking.bookingCode)) {
          t.delete(oldSlotRefs[i]);
          if (oldClaimSnaps[i]?.exists) t.delete(slotClaimRef(db, oldSlotRefs[i].id));
        }
      });

      newSlotRefs.forEach((r, i) => {
        t.set(r, {
          resourceId,
          branchId: resolveBranchId(booking),
          date:          newDate,
          hour:          newSegs[i].start,
          slotSpanMinutes: newSegs[i].span,
          bookingStatus: slotNextStatus,
          paymentStatus: booking.paymentStatus,
          expiresAt:     null,
        });
        t.set(slotClaimRef(db, r.id), {
          bookingId, bookingCode: booking.bookingCode,
          branchId: resolveBranchId(booking), resourceId,
          status: slotNextStatus,
          date: newDate, hour: newSegs[i].start, slotSpanMinutes: newSegs[i].span,
          createdAt: FieldValue.serverTimestamp(), updatedAt: FieldValue.serverTimestamp(),
        });
      });

      return {
        wasPending, nextStatus, partial,
        assignedDurationMinutes: requestedAssign,
        remainderBookingId: partial ? remainderRef.id : null,
        remainderBookingCode: partial ? remainderCode : null,
        remainderDurationMinutes: partial ? currentTotalDur - requestedAssign : 0,
      };
    });
  } catch (e) {
    if (e.customerPolicy) return res.status(409).json({ ok: false, error: e.message });
    const map = {
      BOOKING_MISSING: [404, 'Booking not found'],
      CANCELLED:       [409, 'Cannot reschedule a cancelled booking'],
      EVENT_PASS_NO_RESCHEDULE: [409, 'Event Pass bookings cannot be rescheduled'],
      FINAL_PASS_OUTSIDE_VALIDITY: [409, 'วันใหม่ต้องอยู่ภายในวันหมดอายุของแพ็ก 5 ชั่วโมง'],
      STALE_DURATION:  [409, 'Booking duration changed; reload and try again'],
      STALE_BOOKING:   [409, 'รายการนี้ถูกเปลี่ยนแล้ว กรุณาโหลดใหม่ก่อนเลือกเวลา'],
      PARTIAL_REQUIRES_PENDING: [409, 'Partial assignment is allowed only for a pending-reschedule booking'],
      ALREADY_REFUNDED: [409, 'Cannot split a booking that already has a refund'],
      RECEIPT_EXISTS: [409, 'Void the active receipt before splitting this booking'],
      SLOT_NOT_OPEN:   [409, 'Selected slot is not open'],
      SLOT_TAKEN:      [409, 'Selected slot is already booked'],
    };
    const [code, msg] = map[e.message] || [500, 'Failed to reschedule'];
    if (code === 500) console.error('[reschedule_assign] tx:', e.message);
    return res.status(code).json({ ok: false, error: msg });
  }

  await writeAuditLog(db, {
    actor: adminName, actorRole: customerUid ? 'customer' : session.role, branchId: resolveBranchId(booking),
    action: 'reschedule_assign', targetId: bookingId,
    before: { resourceId: booking.resourceId || RESOURCE_ID, bookingStatus: booking.bookingStatus, date: booking.date, startTime: booking.startTime },
    after:  {
      resourceId, bookingStatus: meta.nextStatus, date: newDate, startTime: newStartTime,
      wasPending: meta.wasPending, partial: meta.partial,
      assignedDurationMinutes: meta.assignedDurationMinutes,
      remainderBookingId: meta.remainderBookingId,
      remainderDurationMinutes: meta.remainderDurationMinutes,
    },
  });

  return res.status(200).json({
    ok: true,
    wasPending: meta.wasPending, nextStatus: meta.nextStatus,
    partial: meta.partial,
    assignedDurationMinutes: meta.assignedDurationMinutes,
    remainderBookingId: meta.remainderBookingId,
    remainderBookingCode: meta.remainderBookingCode,
    remainderDurationMinutes: meta.remainderDurationMinutes,
    newDate, newStartTime, newEndTime,
    booking: {
      id: bookingId, bookingCode: booking.bookingCode, lineUserId: booking.lineUserId ?? null,
      paymentStatus: booking.paymentStatus, googleCalendarEventId: booking.googleCalendarEventId ?? null,
      previousDate: booking.date, previousStartTime: booking.startTime, previousEndTime: booking.endTime,
    },
  });
}

// ════════════════════════════════════════════════════════════════════
// handleRescheduleCancel — best-effort restore a pending-reschedule booking to
// its original slot. Writes an audit entry for BOTH outcomes (restored or not)
// so the restore attempt is always traceable.
// ════════════════════════════════════════════════════════════════════
async function handleRescheduleCancel({ res, adminName, session, db, booking, bookingRef, bookingId }) {
  if (isCoachAddonV2Booking(booking)) {
    return res.status(409).json({ ok: false, code: 'COACH_ADDON_V2_RESCHEDULE_UNSUPPORTED', error: 'Coach Add-on v2 reschedule requires a coach-aware claim transition' });
  }
  if (!hasBranchAccess(session, resolveBranchId(booking))) {
    return res.status(403).json({ ok: false, error: 'No access to this branch' });
  }
  if (!isPendingRescheduleBooking(booking)) {
    return res.status(409).json({ ok: false, error: 'Booking is not pending reschedule' });
  }

  const origDate  = booking.pendingRescheduleFromDate      || booking.previousDate      || booking.date;
  const origStart = booking.pendingRescheduleFromStartTime || booking.previousStartTime || booking.startTime;
  const origEnd   = booking.pendingRescheduleFromEndTime   || booking.previousEndTime   || booking.endTime;
  const resourceId = booking.resourceId || RESOURCE_ID;
  const durMin   = bookingDurationMin(booking);
  const origSegs = (booking.source === 'admin_manual'
    ? manualSegmentsOfRange(origStart, durMin)
    : segmentsOfRange(origStart, durMin)) || [];
  const slotRefs = origSegs.map(x => db.collection('booking_slots').doc(reschedSlotId(resourceId, origDate, x.start)));
  // Cell-level restorability: both 30-min cell docs of every touched hour +
  // the hourly available_slots doc (admin opens whole hours).
  const startMinOrig = origSegs.length ? toMin(origStart) : 0;
  const needCells    = []; for (let m = startMinOrig; m < startMinOrig + durMin; m += 30) needCells.push(m);
  const touchedHours = [...new Set(needCells.map(m => Math.floor(m / 60)))];
  const cellIds  = touchedHours.flatMap(H => [
    reschedSlotId(resourceId, origDate, `${String(H).padStart(2, '0')}:00`),
    reschedSlotId(resourceId, origDate, `${String(H).padStart(2, '0')}:30`),
  ]);
  const cellRefs = cellIds.map(id => db.collection('booking_slots').doc(id));
  const avRefs   = touchedHours.map(H => db.collection('available_slots').doc(reschedSlotId(resourceId, origDate, `${String(H).padStart(2, '0')}:00`)));

  let restored;
  try {
    restored = await db.runTransaction(async (t) => {
      const [avSnaps, cellSnaps, bSnap] = await Promise.all([
        Promise.all(avRefs.map(r => t.get(r))),
        Promise.all(cellRefs.map(r => t.get(r))),
        t.get(bookingRef),
      ]);
      const cellClaimSnaps = await Promise.all(cellIds.map(id => t.get(slotClaimRef(db, id))));
      if (!bSnap.exists) throw new Error('BOOKING_MISSING');
      const bNow = bSnap.data();
      if (!isPendingRescheduleBooking(bNow)) throw new Error('NOT_PENDING');

      // Every touched hour must be open; every needed cell must be free of
      // OTHER bookings' live docs (span-aware; this booking's own docs are ok).
      const hoursOpen = avSnaps.length > 0 && avSnaps.every(s => s.exists && s.data().status === 'open');
      const cellsFree = cellSnaps.every((snap, i) => {
        if (!snap.exists) return true;
        const sd = snap.data();
        if (claimOwnsBooking(cellClaimSnaps[i], sd, bookingId, booking.bookingCode)) return true;
        if (!isLiveBookedSlot(sd)) return true;
        const docMin  = touchedHours[Math.floor(i / 2)] * 60 + (i % 2) * 30;
        const docSpan = sd.slotSpanMinutes === 30 ? 30 : 60;
        return !needCells.some(c => c >= docMin && c < docMin + docSpan);
      });
      const allRestorable = origSegs.length > 0 && hoursOpen && cellsFree;

      if (origDate && origStart && origEnd && allRestorable) {
        const restoredStatus = bNow.paymentStatus === 'pending_review' ? 'pending_review' : 'confirmed';
        slotRefs.forEach((r, i) => {
          t.set(r, {
            resourceId, branchId: resolveBranchId(booking),
            date: origDate, hour: origSegs[i].start, slotSpanMinutes: origSegs[i].span,
            bookingStatus: restoredStatus, paymentStatus: booking.paymentStatus,
            expiresAt: null, updatedAt: FieldValue.serverTimestamp(),
          });
          t.set(slotClaimRef(db, r.id), {
            bookingId, bookingCode: booking.bookingCode,
            branchId: resolveBranchId(booking), resourceId,
            status: restoredStatus,
            date: origDate, hour: origSegs[i].start, slotSpanMinutes: origSegs[i].span,
            createdAt: FieldValue.serverTimestamp(), updatedAt: FieldValue.serverTimestamp(),
          });
        });
        t.update(bookingRef, {
          date: origDate, startTime: origStart, endTime: origEnd,
          bookingSlotIds: slotRefs.map(r => r.id),
          bookingStatus: restoredStatus, pendingReschedule: false,
          pendingRescheduleStatus: 'cancelled_restored',
          cancelledRestoredAt: FieldValue.serverTimestamp(),
          updatedAt: FieldValue.serverTimestamp(),
        });
        return true;
      }
      return false;
    });
  } catch (e) {
    const map = {
      BOOKING_MISSING: [404, 'Booking not found'],
      NOT_PENDING:     [409, 'Booking is not pending reschedule'],
    };
    const [code, msg] = map[e.message] || [500, 'Failed to cancel pending reschedule'];
    if (code === 500) console.error('[reschedule_cancel] tx:', e.message);
    return res.status(code).json({ ok: false, error: msg });
  }

  // QC: audit BOTH outcomes so a failed restore attempt is still traceable.
  await writeAuditLog(db, {
    actor: adminName, actorRole: session.role, branchId: resolveBranchId(booking),
    action: 'reschedule_cancel', targetId: bookingId,
    before: { bookingStatus: booking.bookingStatus, pendingRescheduleStatus: booking.pendingRescheduleStatus || 'pending' },
    after:  restored
      ? { restored: true, bookingStatus: 'confirmed', pendingRescheduleStatus: 'cancelled_restored', date: origDate, startTime: origStart }
      : { restored: false, reason: 'original_slot_unavailable' },
  });

  return res.status(200).json({
    ok: true, restored,
    booking: {
      id: bookingId, bookingCode: booking.bookingCode, lineUserId: booking.lineUserId ?? null,
      paymentStatus: booking.paymentStatus, googleCalendarEventId: booking.googleCalendarEventId ?? null,
      date: origDate, startTime: origStart, endTime: origEnd,
    },
  });
}

// ════════════════════════════════════════════════════════════════════
// handleAssignCoach — admin assigns (or clears) a coach on a booking.
// Sets coachName/coachId + lessonStatus:"assigned". Does NOT touch
// bookingStatus/paymentStatus. Coach actions on the lesson come later via
// coach.html → coach_lesson_update (Coach Phase 2).
// ════════════════════════════════════════════════════════════════════
async function handleAssignCoach({ res, adminName, session, db, booking, bookingSnapshot, bookingRef, bookingId, body }) {
  // Admin only — coaches cannot assign themselves.
  if (!requireRole(session, 'owner', 'ultra_admin', 'branch_manager')) {
    return res.status(403).json({ ok: false, error: 'Requires branch_manager or above' });
  }
  if (!hasBranchAccess(session, resolveBranchId(booking))) {
    return res.status(403).json({ ok: false, error: 'No access to this branch' });
  }
  if (isCoachAddonV2Booking(booking)) {
    return res.status(409).json({ ok: false, code: 'COACH_ADDON_V2_ASSIGN_UNSUPPORTED', error: 'Coach Add-on v2 assignment requires a coach-aware claim transition' });
  }
  if (booking.bookingStatus === 'cancelled') {
    return res.status(409).json({ ok: false, error: 'Cannot assign a coach to a cancelled booking' });
  }

  // Input carries the STABLE coach id (= coaches doc id = login name).
  // (Accept legacy `coachName` too for back-compat.)
  const rawId = typeof body.coachId === 'string' ? body.coachId.trim()
              : typeof body.coachName === 'string' ? body.coachName.trim() : '';

  // ── Unassign (empty coachId) ───────────────────────────────────────
  // Clear all coach fields. lessonStatus is cleared (never left "assigned").
  if (!rawId) {
    try {
      await bookingRef.update({
        coachId:         null,
        coachName:       null,
        lessonStatus:    null,
        coachAssignedAt: null,
        coachAssignedBy: null,
        lessonUpdatedAt: FieldValue.serverTimestamp(),
        updatedAt:       FieldValue.serverTimestamp(),
      }, { lastUpdateTime: bookingSnapshot.updateTime });
    } catch (e) {
      console.error('[assign_coach] unassign:', e.message);
      return res.status(500).json({ ok: false, error: 'Failed to unassign coach' });
    }
    await writeAuditLog(db, {
      actor: adminName, actorRole: session.role, branchId: resolveBranchId(booking),
      action: 'assign_coach', targetId: bookingId,
      before: { coachId: booking.coachId ?? null }, after: { coachId: null },
    });
    return res.status(200).json({ ok: true, coachId: null });
  }

  // ── Assign — coach must exist and be active ────────────────────────
  let coach;
  try {
    const snap = await db.collection('coaches').doc(rawId).get();
    if (!snap.exists) return res.status(404).json({ ok: false, error: `Coach "${rawId}" not found` });
    coach = snap.data();
  } catch (e) {
    console.error('[assign_coach] read coach:', e.message);
    return res.status(500).json({ ok: false, error: 'Failed to read coach' });
  }
  if (coach.active === false) {
    return res.status(409).json({ ok: false, error: 'Coach is inactive' });
  }

  // coachId = stable id (doc id = login name); coachName = display name.
  const coachDisplay = (typeof coach.displayName === 'string' && coach.displayName.trim())
    ? coach.displayName.trim()
    : rawId;

  try {
    await bookingRef.update({
      coachId:         rawId,
      coachName:       coachDisplay,
      lessonStatus:    'assigned',
      coachAssignedAt: FieldValue.serverTimestamp(),
      coachAssignedBy: adminName,
      lessonUpdatedAt: FieldValue.serverTimestamp(),
      updatedAt:       FieldValue.serverTimestamp(),
    }, { lastUpdateTime: bookingSnapshot.updateTime });
  } catch (e) {
    console.error('[assign_coach] write:', e.message);
    return res.status(500).json({ ok: false, error: 'Failed to assign coach' });
  }

  await writeAuditLog(db, {
    actor: adminName, actorRole: session.role, branchId: resolveBranchId(booking),
    action: 'assign_coach', targetId: bookingId,
    before: { coachId: booking.coachId ?? null },
    after:  { coachId: rawId, coachName: coachDisplay, lessonStatus: 'assigned' },
  });
  return res.status(200).json({ ok: true, coachId: rawId, coachName: coachDisplay });
}

// ════════════════════════════════════════════════════════════════════
// handleCoachLessonUpdate — coach (owns the booking) or admin updates the
// lesson lifecycle: check_in / complete / no_show / note. Tracks a SEPARATE
// `lessonStatus` field — NEVER touches bookingStatus/paymentStatus.
// ════════════════════════════════════════════════════════════════════
async function handleCoachLessonUpdate({ res, session, db, booking, bookingSnapshot, bookingRef, bookingId, body }) {
  const isCoach = session.role === 'coach';
  const isAdmin = requireRole(session, 'owner', 'ultra_admin', 'branch_manager', 'branch_staff');
  if (!isCoach && !isAdmin) {
    return res.status(403).json({ ok: false, error: 'Coach or admin only' });
  }
  // A coach may only act on bookings assigned to them.
  // (Coach V2: identity comes from the LINE token bridge — revocation is
  //  per-request via coaches.active/lineUserId, no sessionVersion needed.)
  if (isCoach && booking.coachId !== session.name) {
    return res.status(403).json({ ok: false, error: 'This booking is not assigned to you' });
  }
  if (!hasBranchAccess(session, resolveBranchId(booking))) {
    return res.status(403).json({ ok: false, error: 'No access to this branch' });
  }
  if (!booking.coachId) {
    return res.status(409).json({ ok: false, error: 'No coach assigned to this booking' });
  }
  if (booking.bookingStatus === 'cancelled') {
    return res.status(409).json({ ok: false, error: 'Booking is cancelled' });
  }

  const { lessonAction } = body;
  const VALID = ['check_in', 'complete', 'no_show', 'note'];
  if (!VALID.includes(lessonAction)) {
    return res.status(400).json({ ok: false, error: `Invalid lessonAction. Must be one of: ${VALID.join(', ')}` });
  }
  const hasNote = typeof body.lessonNote === 'string';
  const note    = hasNote ? body.lessonNote.slice(0, 500) : undefined;
  if (lessonAction === 'note' && !hasNote) {
    return res.status(400).json({ ok: false, error: 'lessonNote is required for the note action' });
  }

  const update = {
    lessonUpdatedAt: FieldValue.serverTimestamp(),
    lessonUpdatedBy: session.name,
    updatedAt:       FieldValue.serverTimestamp(),
  };
  if (note !== undefined) update.lessonNote = note;

  // Status actions set lessonStatus + a timestamp — NEVER bookingStatus/paymentStatus.
  if (lessonAction !== 'note') {
    const statusMap = { check_in: 'checked_in', complete: 'completed', no_show: 'no_show' };
    const tsMap     = { check_in: 'coachCheckedInAt', complete: 'coachCompletedAt', no_show: 'coachNoShowAt' };
    update.lessonStatus     = statusMap[lessonAction];
    update[tsMap[lessonAction]] = FieldValue.serverTimestamp();
    // Coach V2 payout lifecycle: a completed lesson with a payout amount
    // becomes PAYABLE — it then appears in the admin "ค้างโอนโค้ช" list.
    // Never downgrade an already-paid payout.
    if (lessonAction === 'complete' &&
        Number(booking.coachPayoutAmount) > 0 &&
        booking.coachPayoutStatus !== 'paid') {
      update.coachPayoutStatus = 'payable';
      update.coachPayoutPayableAt = FieldValue.serverTimestamp();
    }
    if (lessonAction === 'complete' && isCoachAddonV2Booking(booking)) {
      update.bookingState = 'completed';
    }
  }

  try {
    await bookingRef.update(update, { lastUpdateTime: bookingSnapshot.updateTime });
  } catch (e) {
    console.error('[coach_lesson_update] write:', e.message);
    return res.status(500).json({ ok: false, error: 'Failed to update lesson' });
  }

  await writeAuditLog(db, {
    actor: session.name, actorRole: session.role, branchId: resolveBranchId(booking),
    action: 'coach_lesson_update', targetId: bookingId,
    before: { lessonStatus: booking.lessonStatus ?? null },
    after:  { lessonAction, lessonStatus: update.lessonStatus ?? booking.lessonStatus ?? null },
  });
  return res.status(200).json({ ok: true, lessonStatus: update.lessonStatus ?? booking.lessonStatus ?? null });
}

// ════════════════════════════════════════════════════════════════════
// handleCoachPayoutPaid — branch_manager+ records the per-lesson transfer to
// the coach (owner rule: โอนรายคาบ). paid is terminal; a Staff expense is
// created in Finance on today's Bangkok date (idempotent via payoutExpenseId,
// same pattern as refunds). Never touches booking price/paymentStatus.
// ════════════════════════════════════════════════════════════════════
async function handleCoachPayoutPaid({ res, adminName, session, db, booking, bookingSnapshot, bookingRef, bookingId, body }) {
  if (!requireRole(session, 'owner', 'ultra_admin', 'branch_manager')) {
    return res.status(403).json({ ok: false, error: 'Requires branch_manager or above' });
  }
  if (!hasBranchAccess(session, resolveBranchId(booking))) {
    return res.status(403).json({ ok: false, error: 'No access to this branch' });
  }
  const amount = Number(booking.coachPayoutAmount);
  if (!booking.coachId || !(amount > 0)) {
    return res.status(409).json({ ok: false, error: 'Booking has no coach payout' });
  }
  if (booking.coachPayoutStatus === 'paid') {
    return res.status(409).json({ ok: false, error: 'Payout already recorded as paid' });
  }
  // Legacy tolerance: lessons completed before this deploy still say "pending".
  if (booking.lessonStatus !== 'completed') {
    return res.status(409).json({ ok: false, error: 'Lesson is not completed yet' });
  }
  const note = typeof body.note === 'string' ? body.note.trim().slice(0, 200) : '';

  const today = bangkokDateISO();
  const expNote = [
    `Coach payout: ${booking.bookingCode || bookingId}`,
    `coach ${booking.coachName || booking.coachId}`,
    booking.date ? `lesson ${booking.date}` : '',
    (booking.startTime && booking.endTime) ? `${booking.startTime}–${booking.endTime}` : '',
    note ? `| ${note}` : '',
  ].filter(Boolean).join(' ').slice(0, 400);

  const batch = checkedWriteBatch(db, [bookingSnapshot]);
  const existingExpId = booking.payoutExpenseId || null;
  let expId = existingExpId;
  if (existingExpId) {
    batch.update(db.collection('finance_expenses').doc(existingExpId), {
      amount, date: today, note: expNote,
      vendor: String(booking.coachName || booking.coachId).slice(0, 200),
      updatedByAdmin: adminName, updatedAt: FieldValue.serverTimestamp(),
      deleted: false, deletedAt: null, deletedBy: null,
    });
  } else {
    const expRef = db.collection('finance_expenses').doc();
    expId = expRef.id;
    batch.set(expRef, {
      businessUnit: 'ultra_tennis',
      date: today,
      category: 'Staff',
      amount,
      paymentMethod: 'Transfer',
      vendor: String(booking.coachName || booking.coachId).slice(0, 200),
      note: expNote,
      deleted: false,
      autoCreated: true,
      sourceType: 'coach_payout',
      sourceBookingId: bookingId,
      addedByAdmin: adminName,
      createdAt: FieldValue.serverTimestamp(),
      updatedAt: FieldValue.serverTimestamp(),
    });
  }
  batch.update(bookingRef, {
    coachPayoutStatus: 'paid',
    payoutPaidAt:      FieldValue.serverTimestamp(),
    payoutPaidBy:      adminName,
    payoutNote:        note || null,
    payoutExpenseId:   expId,
    updatedAt:         FieldValue.serverTimestamp(),
  });

  try {
    await batch.commit();
  } catch (e) {
    console.error('[coach_payout_paid] commit:', e.message);
    if (e.code === 'ADMIN_DATA_CHANGED') return res.status(409).json({ ok: false, error: e.message });
    return res.status(500).json({ ok: false, error: 'Failed to record payout' });
  }

  console.log(`[coach_payout_paid] ${booking.bookingCode || bookingId} coach:${booking.coachId} ฿${amount} by ${adminName}`);
  await writeAuditLog(db, {
    actor: adminName, actorRole: session.role, branchId: resolveBranchId(booking),
    action: 'coach_payout_paid', targetId: bookingId,
    before: { coachPayoutStatus: booking.coachPayoutStatus ?? 'pending' },
    after:  { coachPayoutStatus: 'paid', amount, payoutExpenseId: expId },
  });
  return res.status(200).json({ ok: true, payoutExpenseId: expId, amount });
}
