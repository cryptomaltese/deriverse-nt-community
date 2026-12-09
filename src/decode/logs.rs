//! Transaction-log decode (spec §1.5): a log line with prefix
//! `Program data: ` that the venue program emitted carries one
//! base64-encoded tag-prefixed Pod report (drv-models `log.rs`; reference
//! decoder kit `logs-decoder.ts`). Other programs emit lines with that
//! prefix: [`venue_lines`] keeps the venue program's (spec Invariant 21).
//! `DeriverseLogEvent` is the tag union over the §1.5 report structs.
//! Unknown tags and non-report lines return `None` (the venue logs many
//! other tags; only the §1.5 set is adapter-relevant). All ids are integer
//! types end to end — nothing routes through f64 (Invariant 8).

use base64::Engine;
use drv_models::log::{
    log_type, PerpChangeLeverageReport, PerpFeesReport, PerpFillOrderReport, PerpFundingReport,
    PerpMassCancelReport, PerpNewOrderReport, PerpOrderCancelReport, PerpOrderRevokeReport,
    PerpPlaceOrderReport, PlaceSwapOrderReport, SpotFeesReport, SpotFillOrderReport,
    SpotMassCancelReport, SpotNewOrderReport, SpotOrderCancelReport, SpotOrderRevokeReport,
    SpotPlaceMassCancelReport, SpotPlaceOrderReport,
};

/// Prefix of a program-data log line.
pub const PROGRAM_DATA_PREFIX: &str = "Program data: ";

/// The line the Solana runtime writes in place of the first line that does
/// not fit under the cap on a transaction's log bytes: the cut (spec §1.5).
/// A later line that still fits is kept: 20 of 48 truncated mainnet logs
/// read 2026-12-09 carry lines after it. Lines are missing from such logs,
/// at and after the marker; none before it.
pub const LOG_TRUNCATED: &str = "Log truncated";

/// Tag union over the §1.5 report structs.
#[derive(Clone, Copy)]
pub enum DeriverseLogEvent {
    SpotPlaceOrder(SpotPlaceOrderReport),           // tag 10
    SpotFillOrder(SpotFillOrderReport),             // tag 11
    SpotNewOrder(SpotNewOrderReport),               // tag 12
    SpotOrderCancel(SpotOrderCancelReport),         // tag 13
    SpotOrderRevoke(SpotOrderRevokeReport),         // tag 14
    SpotFees(SpotFeesReport),                       // tag 15
    SpotPlaceMassCancel(SpotPlaceMassCancelReport), // tag 16
    SpotMassCancel(SpotMassCancelReport),           // tag 17
    PerpPlaceOrder(PerpPlaceOrderReport),           // tag 18
    PerpFillOrder(PerpFillOrderReport),             // tag 19
    PerpNewOrder(PerpNewOrderReport),               // tag 20
    PerpOrderCancel(PerpOrderCancelReport),         // tag 21
    PerpOrderRevoke(PerpOrderRevokeReport),         // tag 22
    PerpFees(PerpFeesReport),                       // tag 23
    PerpFunding(PerpFundingReport),                 // tag 24
    PerpMassCancel(PerpMassCancelReport),           // tag 26
    PerpChangeLeverage(PerpChangeLeverageReport),   // tag 28
    SwapOrder(PlaceSwapOrderReport),                // tag 31
}

fn cast<T: bytemuck::Pod>(payload: &[u8]) -> Option<T> {
    // The venue may append fields in later program versions; require AT
    // LEAST the struct size and read the prefix (tag-prefixed Pod layout;
    // copy-out, alignment-proof).
    let need = std::mem::size_of::<T>();
    if payload.len() < need {
        return None;
    }
    bytemuck::try_pod_read_unaligned(&payload[..need]).ok()
}

/// Decode one raw log line. `None` for non-`Program data:` lines, bad
/// base64, empty payloads, and tags outside the §1.5 set.
#[must_use]
pub fn decode_program_data_line(line: &str) -> Option<DeriverseLogEvent> {
    let b64 = line.strip_prefix(PROGRAM_DATA_PREFIX)?;
    let payload = base64::engine::general_purpose::STANDARD
        .decode(b64.trim())
        .ok()?;
    let tag = *payload.first()?;
    match tag {
        log_type::SPOT_PLACE_ORDER => cast(&payload).map(DeriverseLogEvent::SpotPlaceOrder),
        log_type::SPOT_FILL_ORDER => cast(&payload).map(DeriverseLogEvent::SpotFillOrder),
        log_type::SPOT_NEW_ORDER => cast(&payload).map(DeriverseLogEvent::SpotNewOrder),
        log_type::SPOT_ORDER_CANCEL => cast(&payload).map(DeriverseLogEvent::SpotOrderCancel),
        log_type::SPOT_ORDER_REVOKE => cast(&payload).map(DeriverseLogEvent::SpotOrderRevoke),
        log_type::SPOT_FEES => cast(&payload).map(DeriverseLogEvent::SpotFees),
        log_type::SPOT_PLACE_MASS_CANCEL => {
            cast(&payload).map(DeriverseLogEvent::SpotPlaceMassCancel)
        }
        log_type::SPOT_MASS_CANCEL => cast(&payload).map(DeriverseLogEvent::SpotMassCancel),
        log_type::PERP_PLACE_ORDER => cast(&payload).map(DeriverseLogEvent::PerpPlaceOrder),
        log_type::PERP_FILL_ORDER => cast(&payload).map(DeriverseLogEvent::PerpFillOrder),
        log_type::PERP_NEW_ORDER => cast(&payload).map(DeriverseLogEvent::PerpNewOrder),
        log_type::PERP_ORDER_CANCEL => cast(&payload).map(DeriverseLogEvent::PerpOrderCancel),
        log_type::PERP_ORDER_REVOKE => cast(&payload).map(DeriverseLogEvent::PerpOrderRevoke),
        log_type::PERP_FEES => cast(&payload).map(DeriverseLogEvent::PerpFees),
        log_type::PERP_FUNDING => cast(&payload).map(DeriverseLogEvent::PerpFunding),
        log_type::PERP_MASS_CANCEL => cast(&payload).map(DeriverseLogEvent::PerpMassCancel),
        log_type::PERP_CHANGE_LEVERAGE => cast(&payload).map(DeriverseLogEvent::PerpChangeLeverage),
        log_type::SWAP_ORDER => cast(&payload).map(DeriverseLogEvent::SwapOrder),
        _ => None,
    }
}

/// `Program <id> invoke [<depth>]`: `(id, true)`; `Program <id> success` and
/// `Program <id> failed…`: `(id, false)`; `None` for any other line. An id
/// is base58 text, which no `log:`, `data:` or `return:` is.
fn invocation_edge(line: &str) -> Option<(&str, bool)> {
    let (id, tail) = line.strip_prefix("Program ")?.split_once(' ')?;
    let base58 = |c: char| c.is_ascii_alphanumeric() && !matches!(c, '0' | 'O' | 'I' | 'l');
    if id.is_empty() || !id.chars().all(base58) {
        return None;
    }
    if tail.starts_with("invoke [") {
        Some((id, true))
    } else if tail == "success" || tail.starts_with("failed") {
        Some((id, false))
    } else {
        None
    }
}

/// A transaction's lines (spec §1.5): its log lines before its first
/// [`LOG_TRUNCATED`] line, all of them when it has none.
fn before_cut(logs: &[String]) -> &[String] {
    let cut = logs.iter().position(|l| l == LOG_TRUNCATED);
    &logs[..cut.unwrap_or(logs.len())]
}

/// The `Program data: ` lines of `logs` that the program `program_id`
/// emitted, in log order, among the transaction's lines (spec §1.5,
/// Invariant 21): none at or after a [`LOG_TRUNCATED`] line. A line is the
/// program's iff the innermost `Program <id> invoke [<depth>]` line open
/// before it names `program_id`. An invocation is open until the `Program
/// <id> success` or `Program <id> failed` line of its own id. A program id
/// is base58 text: `Program log: …`, `Program data: …` and `Program return:
/// …` lines open and close nothing, whatever text a program logs.
#[must_use]
pub fn venue_lines<'a>(logs: &'a [String], program_id: &str) -> Vec<&'a str> {
    // The ids of the invocations open, outermost first.
    let mut open: Vec<&str> = Vec::new();
    let mut out = Vec::new();
    for line in before_cut(logs) {
        match invocation_edge(line) {
            Some((id, true)) => open.push(id),
            Some((id, false)) => {
                if open.last() == Some(&id) {
                    open.pop();
                }
            }
            None if line.starts_with(PROGRAM_DATA_PREFIX) && open.last() == Some(&program_id) => {
                out.push(line.as_str());
            }
            None => {}
        }
    }
    out
}

/// A transaction's reports in log order, each with its instrument (spec
/// §1.5): the reports of [`venue_lines`]. A spot report that carries
/// `instr_id` (tags 10, 13, 16, 31) has its own; one that carries none (tags
/// 11, 12, 14, 15, 17) has that of the nearest such report before it, and
/// `None` with none before it. A perp report has `None` and gives none to
/// the lines after it.
#[must_use]
pub fn decode_reports(logs: &[String], program_id: &str) -> Vec<(DeriverseLogEvent, Option<u32>)> {
    let mut heading = None;
    venue_lines(logs, program_id)
        .into_iter()
        .filter_map(decode_program_data_line)
        .map(|event| {
            let own = match &event {
                DeriverseLogEvent::SpotPlaceOrder(r) => Some(r.instr_id.0),
                DeriverseLogEvent::SpotOrderCancel(r) => Some(r.instr_id.0),
                DeriverseLogEvent::SpotPlaceMassCancel(r) => Some(r.instr_id.0),
                DeriverseLogEvent::SwapOrder(r) => Some(r.instr_id.0),
                _ => None,
            };
            if own.is_some() {
                heading = own;
            }
            let instr = match &event {
                DeriverseLogEvent::SpotFillOrder(_)
                | DeriverseLogEvent::SpotNewOrder(_)
                | DeriverseLogEvent::SpotOrderRevoke(_)
                | DeriverseLogEvent::SpotFees(_)
                | DeriverseLogEvent::SpotMassCancel(_) => heading,
                _ => own,
            };
            (event, instr)
        })
        .collect()
}

/// The invocations of `program_id` that open and close among the
/// transaction's lines (spec §1.5): a transaction with a cut is whole when
/// they are as many as its venue instructions (spec §2.1).
#[must_use]
pub fn invocations_closed(logs: &[String], program_id: &str) -> usize {
    let mut open: Vec<&str> = Vec::new();
    let mut closed = 0;
    for line in before_cut(logs) {
        match invocation_edge(line) {
            Some((id, true)) => open.push(id),
            Some((id, false)) if open.last() == Some(&id) => {
                open.pop();
                closed += usize::from(id == program_id);
            }
            _ => {}
        }
    }
    closed
}

/// `true` iff a line equals [`LOG_TRUNCATED`]: the transaction has a cut
/// (spec §1.5).
#[must_use]
pub fn logs_truncated(logs: &[String]) -> bool {
    logs.iter().any(|l| l == LOG_TRUNCATED)
}

#[cfg(test)]
mod tests {
    use super::*;
    use drv_models::new_types::client::ClientId;
    use drv_models::new_types::instrument::InstrId;

    fn line_for<T: bytemuck::Pod>(report: &T) -> String {
        format!(
            "{PROGRAM_DATA_PREFIX}{}",
            base64::engine::general_purpose::STANDARD.encode(bytemuck::bytes_of(report))
        )
    }

    #[test]
    fn spot_place_order_round_trips() {
        let r = SpotPlaceOrderReport {
            tag: log_type::SPOT_PLACE_ORDER,
            side: 0,
            order_id: 987_654_321_012_345,
            qty: 33_000_000,
            price: 152_250_000_000,
            seq_no: 77,
            ..Default::default()
        };
        let Some(DeriverseLogEvent::SpotPlaceOrder(d)) = decode_program_data_line(&line_for(&r))
        else {
            panic!("expected SpotPlaceOrder");
        };
        assert_eq!(d.order_id, 987_654_321_012_345);
        assert_eq!(d.seq_no, 77);
    }

    #[test]
    fn spot_fill_and_cancel_round_trip() {
        let f = SpotFillOrderReport {
            tag: log_type::SPOT_FILL_ORDER,
            order_id: 42,
            seq_no: 78,
            ..Default::default()
        };
        assert!(matches!(
            decode_program_data_line(&line_for(&f)),
            Some(DeriverseLogEvent::SpotFillOrder(d)) if d.order_id == 42
        ));
        let c = SpotOrderCancelReport {
            tag: log_type::SPOT_ORDER_CANCEL,
            order_id: 43,
            seq_no: 79,
            ..Default::default()
        };
        assert!(matches!(
            decode_program_data_line(&line_for(&c)),
            Some(DeriverseLogEvent::SpotOrderCancel(d)) if d.order_id == 43
        ));
    }

    #[test]
    fn spot_new_order_and_fees_round_trip() {
        let n = SpotNewOrderReport {
            tag: log_type::SPOT_NEW_ORDER,
            side: 1,
            qty: 64_514_173,
            crncy: 4_949_518,
            seq_no: 80,
            ..Default::default()
        };
        let Some(e) = decode_program_data_line(&line_for(&n)) else {
            panic!("expected SpotNewOrder");
        };
        let DeriverseLogEvent::SpotNewOrder(d) = e else {
            panic!("expected SpotNewOrder");
        };
        assert_eq!((d.side, d.qty, d.crncy), (1, 64_514_173, 4_949_518));

        let f = SpotFeesReport {
            tag: log_type::SPOT_FEES,
            fees: 246,
            ref_payment: 3,
            seq_no: 81,
            ..Default::default()
        };
        let Some(e) = decode_program_data_line(&line_for(&f)) else {
            panic!("expected SpotFees");
        };
        let DeriverseLogEvent::SpotFees(d) = e else {
            panic!("expected SpotFees");
        };
        assert_eq!((d.fees, d.ref_payment), (246, 3));
    }

    #[test]
    fn revoke_mass_cancel_and_swap_round_trip() {
        let revoke = SpotOrderRevokeReport {
            tag: log_type::SPOT_ORDER_REVOKE,
            side: 1,
            client_id: ClientId(13),
            order_id: 44,
            qty: 5,
            seq_no: 80,
            ..Default::default()
        };
        assert!(matches!(
            decode_program_data_line(&line_for(&revoke)),
            Some(DeriverseLogEvent::SpotOrderRevoke(d))
                if d.order_id == 44 && d.client_id.0 == 13 && d.side == 1 && d.seq_no == 80
        ));
        let head = SpotPlaceMassCancelReport {
            tag: log_type::SPOT_PLACE_MASS_CANCEL,
            client_id: ClientId(13),
            instr_id: InstrId(2),
            seq_no: 81,
            ..Default::default()
        };
        assert!(matches!(
            decode_program_data_line(&line_for(&head)),
            Some(DeriverseLogEvent::SpotPlaceMassCancel(d))
                if d.client_id.0 == 13 && d.instr_id.0 == 2 && d.seq_no == 81
        ));
        let one = SpotMassCancelReport {
            tag: log_type::SPOT_MASS_CANCEL,
            order_id: 45,
            qty: 7,
            seq_no: 82,
            ..Default::default()
        };
        assert!(matches!(
            decode_program_data_line(&line_for(&one)),
            Some(DeriverseLogEvent::SpotMassCancel(d)) if d.order_id == 45 && d.qty == 7
        ));
        let swap = PlaceSwapOrderReport {
            tag: log_type::SWAP_ORDER,
            instr_id: InstrId(3),
            seq_no: 83,
            ..Default::default()
        };
        assert!(matches!(
            decode_program_data_line(&line_for(&swap)),
            Some(DeriverseLogEvent::SwapOrder(d)) if d.instr_id.0 == 3 && d.seq_no == 83
        ));
    }

    fn place(instr: u32) -> String {
        line_for(&SpotPlaceOrderReport {
            tag: log_type::SPOT_PLACE_ORDER,
            instr_id: InstrId(instr),
            ..Default::default()
        })
    }

    fn fill() -> String {
        line_for(&SpotFillOrderReport {
            tag: log_type::SPOT_FILL_ORDER,
            ..Default::default()
        })
    }

    const VENUE: &str = "DRVSpZ2YUYYKgZP8XtLhAGtT1zYSCKzeHfb4DgRnrgqD";
    const OTHER: &str = "Sett1erwx2eqT5A8uvu8GBxDFT2W5TNnhirL7hLmb8m";

    /// `lines` inside one top-level invocation of the venue program.
    fn venue(lines: &[String]) -> Vec<String> {
        let mut v = vec![format!("Program {VENUE} invoke [1]")];
        v.extend_from_slice(lines);
        v.push(format!("Program {VENUE} success"));
        v
    }

    fn instruments(lines: &[String]) -> Vec<Option<u32>> {
        decode_reports(&venue(lines), VENUE)
            .into_iter()
            .map(|(_, i)| i)
            .collect()
    }

    fn lines(ls: &[&str]) -> Vec<String> {
        ls.iter().map(|l| (*l).to_string()).collect()
    }

    /// The `order_id` of each tag-10 report read.
    fn placed(logs: &[String], program_id: &str) -> Vec<i64> {
        decode_reports(logs, program_id)
            .into_iter()
            .filter_map(|(e, _)| match e {
                DeriverseLogEvent::SpotPlaceOrder(p) => Some(p.order_id),
                _ => None,
            })
            .collect()
    }

    fn place_order(order_id: i64) -> String {
        line_for(&SpotPlaceOrderReport {
            tag: log_type::SPOT_PLACE_ORDER,
            order_id,
            ..Default::default()
        })
    }

    /// Spec §1.5, Invariant 21: a line is a report only when the innermost
    /// invocation open before it is the venue program's. Orders 1 to 8 are
    /// logged by another program, or outside any invocation; 10 to 13 by the
    /// venue program, at depth 1, at depth 3, and after an inner program of
    /// its own returned.
    #[test]
    fn a_line_is_a_report_only_inside_an_invocation_of_the_venue_program() {
        let mut logs = vec![place_order(1)];
        logs.push(format!("Program {OTHER} invoke [1]"));
        logs.push(place_order(2));
        logs.push(format!("Program {VENUE} invoke [2]"));
        logs.push(place_order(10));
        logs.push(format!("Program {OTHER} invoke [3]"));
        logs.push(place_order(3));
        logs.push(format!("Program {OTHER} success"));
        logs.push(place_order(11));
        logs.push(format!(
            "Program {VENUE} consumed 39972 of 186781 compute units"
        ));
        logs.push(format!("Program {VENUE} success"));
        logs.push(place_order(4));
        logs.push(format!("Program {OTHER} invoke [2]"));
        logs.push(format!("Program {OTHER} invoke [3]"));
        logs.push(format!("Program {VENUE} invoke [4]"));
        logs.push(place_order(12));
        logs.push(format!("Program {VENUE} success"));
        logs.push(place_order(5));
        logs.push(format!("Program {OTHER} success"));
        logs.push(format!("Program {OTHER} failed: custom program error: 0x1"));
        logs.push(place_order(6));
        logs.push(format!("Program {OTHER} success"));
        logs.push(place_order(7));
        logs.push(format!("Program {VENUE} invoke [1]"));
        logs.push(place_order(13));
        logs.push(format!(
            "Program {VENUE} failed: custom program error: 0xd2"
        ));
        logs.push(place_order(8));
        assert_eq!(placed(&logs, VENUE), [10, 11, 12, 13]);
        // The same logs read for the other program: its own lines.
        assert_eq!(placed(&logs, OTHER), [2, 3, 4, 5, 6]);
    }

    /// A program logs any text it likes: none of it opens or closes an
    /// invocation. Each of these lines stands between the venue program's
    /// `invoke` and a report, or tries to open the venue program's invocation
    /// from inside another's.
    #[test]
    fn text_a_program_logs_opens_and_closes_no_invocation() {
        for logged in [
            "Program log: success",
            "Program log: invoke [1]",
            "Program log: failed: custom program error: 0x1",
            "Program data: success",
            "Program return: DRVSpZ2YUYYKgZP8XtLhAGtT1zYSCKzeHfb4DgRnrgqD AQ==",
            "Program failed to complete: exceeded CUs meter at BPF instruction",
            "Program is not deployed",
            "Program consumption: 100 units remaining",
            "success",
        ] {
            let mut logs = vec![format!("Program {VENUE} invoke [1]")];
            logs.push(logged.to_string());
            logs.push(place_order(10));
            logs.push(format!("Program {VENUE} success"));
            assert_eq!(placed(&logs, VENUE), [10], "{logged}");
        }
        for logged in [
            format!("Program log: Program {VENUE} invoke [2]"),
            format!("Program log: {VENUE} invoke [2]"),
            format!("Program data: {VENUE} invoke [2]"),
            format!("Program  {VENUE} invoke [2]"),
            format!("program {VENUE} invoke [2]"),
        ] {
            let mut logs = vec![format!("Program {OTHER} invoke [1]")];
            logs.push(logged.clone());
            logs.push(place_order(1));
            logs.push(format!("Program {OTHER} success"));
            assert_eq!(placed(&logs, VENUE), Vec::<i64>::new(), "{logged}");
        }
        // The close of another program's id does not close the venue's.
        let logs = lines(&[
            &format!("Program {VENUE} invoke [1]"),
            &format!("Program {OTHER} success"),
            &place_order(10),
        ]);
        assert_eq!(placed(&logs, VENUE), [10]);
    }

    /// Spec §1.5: a report without `instr_id` belongs to the instrument of
    /// the nearest report before it that carries one.
    #[test]
    fn a_report_without_an_instrument_takes_the_one_of_the_report_that_heads_it() {
        let logs = vec![
            "Program log: Instruction: NewSpotOrder".to_string(),
            place(0),
            fill(),
            line_for(&SpotNewOrderReport {
                tag: log_type::SPOT_NEW_ORDER,
                ..Default::default()
            }),
            line_for(&SpotFeesReport {
                tag: log_type::SPOT_FEES,
                ..Default::default()
            }),
            line_for(&SpotOrderCancelReport {
                tag: log_type::SPOT_ORDER_CANCEL,
                instr_id: InstrId(3),
                ..Default::default()
            }),
            line_for(&SpotOrderRevokeReport {
                tag: log_type::SPOT_ORDER_REVOKE,
                ..Default::default()
            }),
            line_for(&SpotPlaceMassCancelReport {
                tag: log_type::SPOT_PLACE_MASS_CANCEL,
                instr_id: InstrId(5),
                ..Default::default()
            }),
            line_for(&SpotMassCancelReport {
                tag: log_type::SPOT_MASS_CANCEL,
                ..Default::default()
            }),
            "Program log: between two reports".to_string(),
            line_for(&SpotMassCancelReport {
                tag: log_type::SPOT_MASS_CANCEL,
                ..Default::default()
            }),
            line_for(&PlaceSwapOrderReport {
                tag: log_type::SWAP_ORDER,
                instr_id: InstrId(7),
                ..Default::default()
            }),
            fill(),
        ];
        assert_eq!(
            instruments(&logs),
            [0, 0, 0, 0, 3, 3, 5, 5, 5, 7, 7].map(Some).to_vec()
        );
    }

    #[test]
    fn a_report_with_no_instrument_before_it_has_none() {
        assert_eq!(
            instruments(&[fill(), place(2), fill()]),
            [None, Some(2), Some(2)]
        );
    }

    /// A perp report carries an `instr_id` and is not one of the four tags
    /// §1.5 names: it has no instrument here and gives none.
    #[test]
    fn a_perp_report_neither_has_nor_gives_an_instrument() {
        let perp = line_for(&PerpPlaceOrderReport {
            tag: log_type::PERP_PLACE_ORDER,
            instr_id: InstrId(9),
            ..Default::default()
        });
        assert_eq!(
            instruments(&[place(1), perp, fill()]),
            [Some(1), None, Some(1)]
        );
    }

    /// Spec §1.5, Invariant 21: a transaction's lines end at its first `Log
    /// truncated` line. A report before it is read; none at or after it,
    /// though the runtime keeps later lines that fit: here a line of the
    /// venue invocation the cut fell in, and a whole invocation of the venue
    /// program after the cut. Text a program logs is no cut.
    #[test]
    fn a_line_at_or_after_the_cut_is_no_report() {
        let logs = vec![
            format!("Program {OTHER} invoke [1]"),
            format!("Program {VENUE} invoke [2]"),
            place_order(10),
            "Program log: Log truncated".to_string(),
            place_order(11),
            format!("Program {VENUE} success"),
            format!("Program {VENUE} invoke [2]"),
            place_order(12),
            LOG_TRUNCATED.to_string(),
            place_order(13),
            format!("Program {VENUE} success"),
            format!("Program {VENUE} invoke [2]"),
            place_order(14),
            format!("Program {VENUE} success"),
            LOG_TRUNCATED.to_string(),
            format!("Program {OTHER} success"),
        ];
        assert_eq!(placed(&logs, VENUE), [10, 11, 12]);
        assert_eq!(venue_lines(&logs, VENUE).len(), 3);
    }

    #[test]
    fn truncation_marker_detected() {
        let lines = |ls: &[&str]| ls.iter().map(|l| (*l).to_string()).collect::<Vec<_>>();
        assert!(logs_truncated(&lines(&[
            "Program DRVSpZ2YUYYKgZP8XtLhAGtT1zYSCKzeHfb4DgRnrgqD invoke [1]",
            "Log truncated",
        ])));
        assert!(!logs_truncated(&lines(&[
            "Program DRVSpZ2YUYYKgZP8XtLhAGtT1zYSCKzeHfb4DgRnrgqD invoke [1]",
            "Program log: Log truncated",
            "Log truncated now",
        ])));
        assert!(!logs_truncated(&[]));
    }

    #[test]
    fn non_report_lines_are_none() {
        assert!(decode_program_data_line("Program log: Instruction: NewSpotOrder").is_none());
        assert!(decode_program_data_line("Program data: !!!not-base64!!!").is_none());
        assert!(decode_program_data_line("Program data: ").is_none());
        // Unknown tag (200) — payload decodes, tag unmatched.
        let unk = format!(
            "{PROGRAM_DATA_PREFIX}{}",
            base64::engine::general_purpose::STANDARD.encode([200u8, 0, 0, 0])
        );
        assert!(decode_program_data_line(&unk).is_none());
    }

    #[test]
    fn truncated_payload_is_none_not_panic() {
        let short = format!(
            "{PROGRAM_DATA_PREFIX}{}",
            base64::engine::general_purpose::STANDARD.encode([log_type::SPOT_FILL_ORDER, 1, 2])
        );
        assert!(decode_program_data_line(&short).is_none());
    }
}
