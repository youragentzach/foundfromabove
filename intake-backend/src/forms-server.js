// Worker-served forms for the no-JavaScript pathway. Field names, required
// rules, and option values mirror the live request.html and apply.html exactly.
// The only additions are the hidden intake_token (the server issued, one-intent
// idempotency key) and the honeypot. These pages need no JavaScript at all:
// submit, retry, browser back, and double post all reuse the same token, so a
// retry finds the original receipt instead of creating a second submission.

function esc(s) { return String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/"/g, "&quot;"); }

// The fine print and legal links below mirror the live forms' own submission
// copy, reconciled with what this backend actually does: the submission is
// stored in the intake system (not emailed by the form), a notification is
// sent to the team from that stored record, and the receipt confirms storage
// only. No follow-up or callback commitment is added. Links are absolute to
// the main site because this form is served from the intake origin. Wording
// changes to terms or privacy themselves are a cutover copy review item
// (CUTOVER.md), not something this file decides.
const LEGAL_LINKS = `<p><a href="https://foundfromabove.com/terms.html">Terms of Use</a> &middot; <a href="https://foundfromabove.com/privacy.html">Privacy Policy</a></p>`;

function shell(title, inner, finePrint = "") {
  return `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>${esc(title)}</title></head><body><main><h1>${esc(title)}</h1>${inner}${finePrint}${LEGAL_LINKS}</main></body></html>`;
}

const SEARCH_FINE_PRINT = `<p>Submitting saves your request in our intake system and shows you a receipt number. That receipt confirms your request was stored; it is not a callback. By submitting, you agree to our <a href="https://foundfromabove.com/terms.html">Terms of Use</a> and <a href="https://foundfromabove.com/privacy.html">Privacy Policy</a>. A thermal search improves the odds but does not guarantee a recovery.</p>`;
const PILOT_FINE_PRINT = `<p>Submitting saves your application in our intake system and shows you a receipt number. That receipt confirms your application was stored; it is not a callback. We verify credentials before any listing goes live. By applying, you agree to our <a href="https://foundfromabove.com/terms.html">Terms of Use</a> and <a href="https://foundfromabove.com/privacy.html">Privacy Policy</a>.</p>`;

export function renderNoJsForm({ formType, token, action }) {
  const hidden = `<input type="hidden" name="intake_token" value="${esc(token)}">
    <div style="display:none" aria-hidden="true"><label>Company website<input type="text" name="company_website" tabindex="-1" autocomplete="off"></label></div>`;
  const person = `
    <div><label>Your name *<input type="text" name="name" required autocomplete="name"></label></div>
    <div><label>Phone *<input type="tel" name="phone" required autocomplete="tel"></label></div>
    <div><label>Email *<input type="email" name="email" required autocomplete="email"></label></div>
    <div><label>City *<input type="text" name="city" required></label></div>
    <div><label>State *<input type="text" name="state" required></label></div>`;
  if (formType === "search_request") {
    return shell("Request a search", `
    <p>This form works without JavaScript. Do not change any details while a submission is unresolved: whichever version is stored first under your reference is the one kept, and the other is refused as a conflict. That is not always the first one you sent, because a timed-out submission can still be stored afterwards. If you resubmit with exactly the same details, you will see the original receipt and no second request is created. If a version with different details was already stored, the change is refused and the stored one kept.</p>
    <form action="${esc(action)}" method="POST">${hidden}${person}
      <div><label>What was lost? *<select name="what_was_lost" required>
        <option value="">Choose one</option><option value="Deer">Deer</option>
        <option value="Pet">Pet (dog, cat, or other)</option><option value="Livestock">Livestock</option>
      </select></label></div>
      <div><label>Date and time lost<input type="datetime-local" name="date_time_lost"></label></div>
      <div><label>How urgent is this?<select name="urgency">
        <option value="">Choose one</option><option value="As soon as possible">As soon as possible</option>
        <option value="Today">Today</option><option value="Within 24 to 48 hours">Within 24 to 48 hours</option>
        <option value="Planning ahead">Planning ahead</option>
      </select></label></div>
      <div><label>Property details<textarea name="property_details"></textarea></label></div>
      <div><label>Description<textarea name="description"></textarea></label></div>
      <button type="submit">Send search request</button>
    </form>`, SEARCH_FINE_PRINT);
  }
  return shell("Pilot application", `
    <p>This form works without JavaScript. Do not change any details while a submission is unresolved: whichever version is stored first under your reference is the one kept, and the other is refused as a conflict. That is not always the first one you sent, because a timed-out submission can still be stored afterwards. If you resubmit with exactly the same details, you will see the original receipt and no second application is created. If a version with different details was already stored, the change is refused and the stored one kept.</p>
    <form action="${esc(action)}" method="POST">${hidden}
      <div><label>Your name *<input type="text" name="name" required autocomplete="name"></label></div>
      <div><label>Business name<input type="text" name="business_name"></label></div>
      <div><label>Phone *<input type="tel" name="phone" required autocomplete="tel"></label></div>
      <div><label>Email *<input type="email" name="email" required autocomplete="email"></label></div>
      <div><label>City *<input type="text" name="city" required></label></div>
      <div><label>State *<input type="text" name="state" required></label></div>
      <div><label>Service radius (miles)<input type="number" name="service_radius_miles" min="0" inputmode="numeric"></label></div>
      <fieldset><legend>Services offered (check all that apply)</legend>
        <label><input type="checkbox" name="service_deer_recovery" value="Yes"> Deer recovery</label>
        <label><input type="checkbox" name="service_pet_search" value="Yes"> Pet search</label>
        <label><input type="checkbox" name="service_livestock_recovery" value="Yes"> Livestock recovery</label>
        <label><input type="checkbox" name="service_herd_survey" value="Yes"> Herd survey</label>
      </fieldset>
      <div><label>Aircraft and thermal camera model<input type="text" name="aircraft_and_thermal_camera"></label></div>
      <fieldset><legend>FAA Part 107?</legend>
        <label><input type="radio" name="part_107" value="Yes"> Yes</label>
        <label><input type="radio" name="part_107" value="No"> No</label>
      </fieldset>
      <fieldset><legend>Insured?</legend>
        <label><input type="radio" name="insured" value="Yes"> Yes</label>
        <label><input type="radio" name="insured" value="No"> No</label>
      </fieldset>
      <div><label>Typical pricing<input type="text" name="typical_pricing"></label></div>
      <div><label>Website or social link<input type="text" name="website_or_social"></label></div>
      <div><label>Anything else<textarea name="anything_else"></textarea></label></div>
      <button type="submit">Send pilot application</button>
    </form>`, PILOT_FINE_PRINT);
}

export function renderResultPage({ title, receiptId, lines }) {
  const receipt = receiptId ? `<p>Receipt: <strong>${esc(receiptId)}</strong>. Keep this number.</p>` : "";
  return shell(title, `${receipt}${lines.map(l => `<p>${l}</p>`).join("")}`);
}
