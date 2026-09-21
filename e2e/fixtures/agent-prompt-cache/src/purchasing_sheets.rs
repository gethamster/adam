//! Ported from eve's `agent-prompt-cache/purchasing-sheets.ts`. `notes` is abridged (eve's
//! original is several paragraphs per sheet, sized deliberately to exercise real provider
//! prompt-cache reuse) since every eval that reads it is `t.skip`-ped here (no live provider in
//! this sandbox); the shape — five sheets, each with a title, a review question, findings, and
//! background notes — is preserved for a future real-model run.
pub struct PurchasingSheet {
    pub title: &'static str,
    pub question: &'static str,
    pub findings: &'static str,
    pub notes: &'static str,
}

pub const PURCHASING_SHEETS: &[PurchasingSheet] = &[
    PurchasingSheet {
        title: "Workshop materials",
        question: "Check whether the stationery quantities cover the planned workshops.",
        findings: "The stationery order covers eight workshops, with two unopened packs of paper reserved for replacements.",
        notes: "Alice is preparing materials for eight drawing workshops at the community centre, twelve places each. The order includes ten packs of drawing paper, six boxes of coloured pencils, four rolls of masking tape, and a carton of reusable folders; eight paper packs go to the scheduled sessions and two remain unopened in the storeroom as replacements.",
    },
    PurchasingSheet {
        title: "Delivery timetable",
        question: "Confirm that the deliveries leave enough time to prepare the rooms.",
        findings: "Both deliveries are scheduled before Friday lunch, leaving the afternoon available for room preparation.",
        notes: "The stationery supplier has a Thursday slot between ten and eleven; the equipment hire company arrives Friday between nine and half past ten. Friday afternoon is reserved for moving tables, setting out signs, and placing materials in the workshop rooms.",
    },
    PurchasingSheet {
        title: "Receiving and storage",
        question: "Check that each delivery has a receiving contact and a suitable storage location.",
        findings: "The caretaker receives hired equipment in the hall; the reception coordinator signs for stationery and stores it upstairs.",
        notes: "The caretaker signs for the hired display stands and book trolleys at the side entrance. The reception coordinator signs for the stationery at the front desk and moves it to the upstairs cupboard using the existing lift.",
    },
    PurchasingSheet {
        title: "Purchasing allowance",
        question: "Compare the confirmed purchases with the available planning allowance.",
        findings: "The confirmed purchases total 460 against a planning allowance of 600; the optional shelving order remains deferred.",
        notes: "Bob set aside a planning allowance of 600. The stationery quotation is 180, the display stands and trolleys cost 240, and printed signage costs 40 — 460 confirmed, leaving 140 available for small adjustments.",
    },
    PurchasingSheet {
        title: "Packing and returns",
        question: "Review the plan for returning hired items and storing leftover materials.",
        findings: "Volunteers pack the hired stands on Sunday, and the caretaker handles Monday collection after the remaining stationery is counted.",
        notes: "The last workshop ends at four on Sunday. Volunteers then fold the display stands, check the book trolleys, and bring the hired items back to the ground-floor hall for Monday morning collection.",
    },
];
