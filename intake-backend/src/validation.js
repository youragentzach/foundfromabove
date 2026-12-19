// v2: field schemas preserve the live form field names exactly (request.html, apply.html).
// No field is renamed, added to the durable record beyond these lists plus system
// fields, or collected that the live forms do not already collect, except the
// honeypot and submission_id, which are abuse and idempotency controls, never stored
// as personal data (honeypot) or shown publicly (submission_id is a dedupe key).

const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/;
const MAX = { short: 200, medium: 500, long: 5000 };

function clean(value) {
  if (value === undefined || value === null) return "";
  return String(value).trim();
}
function tooLong(value, limit) { return value.length > limit; }

function basePerson(fields, errors) {
  const out = {};
  out.name = clean(fields.name);
  out.phone = clean(fields.phone);
  out.email = clean(fields.email).toLowerCase();
  out.city = clean(fields.city);
  out.state = clean(fields.state);
  if (!out.name) errors.push("name_required");
  if (!out.phone) errors.push("phone_required");
  if (!out.email || !EMAIL_RE.test(out.email)) errors.push("email_invalid");
  if (!out.city) errors.push("city_required");
  if (!out.state) errors.push("state_required");
  for (const k of ["name", "phone", "email", "city", "state"]) {
    if (tooLong(out[k], MAX.short)) errors.push(k + "_too_long");
  }
  return out;
}

const WHAT_LOST = ["Deer", "Pet", "Livestock"];
const URGENCY = ["", "As soon as possible", "Today", "Within 24 to 48 hours", "Planning ahead"];

export function validateSearchRequest(fields) {
  const errors = [];
  const out = basePerson(fields, errors);
  out.what_was_lost = clean(fields.what_was_lost);
  if (!WHAT_LOST.includes(out.what_was_lost)) errors.push("what_was_lost_invalid");
  out.date_time_lost = clean(fields.date_time_lost);
  out.urgency = clean(fields.urgency);
  if (!URGENCY.includes(out.urgency)) errors.push("urgency_invalid");
  out.property_details = clean(fields.property_details);
  out.description = clean(fields.description);
  if (tooLong(out.property_details, MAX.long)) errors.push("property_details_too_long");
  if (tooLong(out.description, MAX.long)) errors.push("description_too_long");
  if (tooLong(out.date_time_lost, MAX.short)) errors.push("date_time_lost_too_long");
  return { ok: errors.length === 0, errors, data: out };
}

// Live apply.html (verified against the live repository source on 2026-12-19)
// sends the four services as DISTINCT checkbox names, each with value "Yes"
// when checked and entirely absent when unchecked. There is no
// services_offered field on the live form; v1's handling of one would have
// lost every service selection. The record stores each service as "Yes" or
// null (absent), which is lossless: checked versus not checked is all the
// live form can express.
const SERVICE_FIELDS = ["service_deer_recovery", "service_pet_search", "service_livestock_recovery", "service_herd_survey"];
const YES_NO = ["", "Yes", "No"];

export function validatePilotApplication(fields) {
  const errors = [];
  const out = basePerson(fields, errors);
  out.business_name = clean(fields.business_name);
  const radiusRaw = clean(fields.service_radius_miles);
  out.service_radius_miles = null;
  if (radiusRaw !== "") {
    const n = Number(radiusRaw);
    if (!Number.isFinite(n) || n < 0 || n > 10000) errors.push("service_radius_miles_invalid");
    else out.service_radius_miles = n;
  }
  for (const f of SERVICE_FIELDS) {
    const v = clean(fields[f]);
    if (v === "") out[f] = null; // unchecked: absent from the submission
    else if (v === "Yes") out[f] = "Yes";
    else errors.push(f + "_invalid");
  }
  out.aircraft_and_thermal_camera = clean(fields.aircraft_and_thermal_camera);
  out.part_107 = clean(fields.part_107);
  out.insured = clean(fields.insured);
  if (!YES_NO.includes(out.part_107)) errors.push("part_107_invalid");
  if (!YES_NO.includes(out.insured)) errors.push("insured_invalid");
  out.typical_pricing = clean(fields.typical_pricing);
  out.website_or_social = clean(fields.website_or_social);
  out.anything_else = clean(fields.anything_else);
  if (tooLong(out.business_name, MAX.short)) errors.push("business_name_too_long");
  if (tooLong(out.aircraft_and_thermal_camera, MAX.medium)) errors.push("aircraft_too_long");
  if (tooLong(out.typical_pricing, MAX.medium)) errors.push("typical_pricing_too_long");
  if (tooLong(out.website_or_social, MAX.medium)) errors.push("website_or_social_too_long");
  if (tooLong(out.anything_else, MAX.long)) errors.push("anything_else_too_long");
  return { ok: errors.length === 0, errors, data: out };
}

export const VALIDATORS = {
  "search_request": validateSearchRequest,
  "pilot_application": validatePilotApplication,
};
