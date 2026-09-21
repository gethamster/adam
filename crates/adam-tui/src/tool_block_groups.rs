//! Port of eve's `cli/dev/tui/tool-block-groups.ts`.
//!
//! Groups consecutive tool calls into one collapsible section and tracks their lifecycle:
//! coalesces presentation only — each member keeps its own call id and lifecycle, so the caller
//! that consumes a [`ToolBlockDisplayGroup`] must remove its members by identity, never by
//! prefix length.
//!
//! A contiguous run of equivalent tool calls is partitioned by status, so a batch with
//! interleaved outcomes renders as one succeeded aggregate and one failed aggregate instead of
//! fragmenting on every status flip. A contiguous run of same-named subagent calls coalesces the
//! repeated headers into one counted header, reorders the interleaved children call by call, and
//! elides all but the newest [`MAX_VISIBLE_SUBAGENT_RUN_CHILDREN`] children behind a `… +N more`
//! row. Captured log writes coalesce per [`GroupToolBlocksOptions::log_coalescing`].
//!
//! Depends on `crate::blocks` (eve's `blocks.ts`) for [`Block`], [`DisplayBlock`],
//! [`BlockKind`], [`ToolStatus`], [`ToolGroupItem`] and `LogVisibility`, owned elsewhere in this
//! workspace. `DisplayBlock` there is `Block` plus the three display-only fields
//! (`tool_group_items`/`elided`/`closes_rail`), composed (not flattened) behind `Deref`/
//! `DerefMut<Target = Block>` — so every `Block` field reads and writes through a `DisplayBlock`
//! exactly as it would on eve's structurally-extended TS type, and `DisplayBlock::from(block)`
//! is eve's `{ ...block }` promotion. Optional booleans (`live?`, `expanded?`) stay
//! `Option<bool>` there too, so `undefined`/`false`/`true` compare the way eve's `!== false` /
//! `=== true` checks do.
//!
//! eve keys its `anchors`/`buckets` maps by object *reference* (`Map<Block, ...>`), which Rust
//! value types cannot do safely (two structurally-identical-but-distinct blocks would collide).
//! This port keys those maps by each block's *index* in the input slice instead — every position
//! is unique by construction, so index identity is exactly reference identity here, without the
//! risk a content-keyed map would carry.

use std::cmp::Reverse;
use std::collections::HashMap;

use crate::blocks::{Block, BlockKind, DisplayBlock, LogVisibility, ToolGroupItem, ToolStatus};
use crate::tool_presentation::tool_base_name;

/// One coalesced call's row beneath an aggregated tool header, alongside the presentation copy
/// it renders with. eve's `ToolBlockDisplayGroup`.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolBlockDisplayGroup {
    /// The execution blocks this group stands for. Never empty.
    pub members: Vec<Block>,
    /// The synthesized (or, for an un-grouped call, original) presentation to render.
    pub display: DisplayBlock,
}

/// How captured log writes coalesce. eve's `GroupToolBlocksOptions.logCoalescing`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LogCoalescing {
    /// For the live block window: merges every write of one source across the whole input into
    /// a single section appended after the rest — a process stream is continuous, so
    /// interleaved activity must not fragment it — and the section commits as one cluster at the
    /// turn boundary.
    #[default]
    Window,
    /// For committed-transcript rebuilds: merges only contiguous writes, so a `/loglevel` toggle
    /// re-renders history at its committed positions instead of relocating every past write to
    /// the end.
    Runs,
}

/// eve's `GroupToolBlocksOptions`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GroupToolBlocksOptions {
    /// How captured log writes coalesce; defaults to [`LogCoalescing::Window`].
    pub log_coalescing: LogCoalescing,
}

/// Groups a block stream for display. eve's `groupToolBlocksForDisplay`.
#[must_use]
pub fn group_tool_blocks_for_display(
    blocks: &[Block],
    options: GroupToolBlocksOptions,
) -> Vec<ToolBlockDisplayGroup> {
    if options.log_coalescing == LogCoalescing::Window {
        // Bucket every write by (source, visibility) and anchor each bucket's ready-made merged
        // group at its NEWEST member: the section renders where the last write landed, so
        // everything that happened after it displays after it. Non-anchor members simply drop
        // from the walk — they ride the anchored group's member list.
        let mut bucket_order: Vec<String> = Vec::new();
        let mut buckets: HashMap<String, Vec<usize>> = HashMap::new();
        for (index, block) in blocks.iter().enumerate() {
            if !is_groupable_log_write(block) {
                continue;
            }
            let key = log_bucket_key(block);
            let indices = buckets.entry(key.clone()).or_insert_with(|| {
                bucket_order.push(key.clone());
                Vec::new()
            });
            indices.push(index);
        }
        let mut anchors: HashMap<usize, ToolBlockDisplayGroup> = HashMap::new();
        for key in &bucket_order {
            let indices = &buckets[key];
            let members: Vec<Block> = indices.iter().map(|&i| blocks[i].clone()).collect();
            let anchor_index = *indices
                .last()
                .expect("bucket built from at least one index");
            anchors.insert(anchor_index, coalesce_log_bucket(members));
        }
        group_blocks(blocks, Some(&anchors))
    } else {
        group_blocks(blocks, None)
    }
}

fn group_blocks(
    blocks: &[Block],
    log_anchors: Option<&HashMap<usize, ToolBlockDisplayGroup>>,
) -> Vec<ToolBlockDisplayGroup> {
    let mut groups: Vec<ToolBlockDisplayGroup> = Vec::new();
    let mut index = 0usize;
    while index < blocks.len() {
        let first = &blocks[index];

        if is_groupable_log_write(first) {
            if let Some(anchors) = log_anchors {
                // Window mode: only a bucket's newest member emits its prebuilt merged group,
                // at the last write's position.
                if let Some(group) = anchors.get(&index) {
                    groups.push(group.clone());
                }
                index += 1;
                continue;
            }
            let mut run_len = 1;
            while index + run_len < blocks.len() && is_groupable_log_write(&blocks[index + run_len])
            {
                run_len += 1;
            }
            groups.extend(coalesce_log_writes(&blocks[index..index + run_len]));
            index += run_len;
            continue;
        }

        if first.kind == BlockKind::Subagent && first.subagent_call_id.is_some() {
            let (consumed, mut sub_groups) = collect_subagent_run(blocks, index, log_anchors);
            groups.append(&mut sub_groups);
            index += consumed;
            continue;
        }

        // Inside a subagent's flow, a settled tool run directly followed by a message condenses
        // to one multi-kind row — the message is the story, the tools its footnote. Failed
        // calls ride the run without breaking it: they group with the other tools but stay
        // itemized as their own rows, because an error must not vanish into a count.
        if is_condensable_child_tool(first) {
            let mut run_len = 1;
            while index + run_len < blocks.len() {
                let candidate = &blocks[index + run_len];
                if candidate.subagent_call_id != first.subagent_call_id {
                    break;
                }
                if !is_condensable_child_tool(candidate) && !is_itemized_child_failure(candidate) {
                    break;
                }
                run_len += 1;
            }
            let run = &blocks[index..index + run_len];
            let next = blocks.get(index + run_len);
            let condensable: Vec<Block> = run
                .iter()
                .filter(|block| is_condensable_child_tool(block))
                .cloned()
                .collect();
            let next_continues_run = next.is_some_and(|next| {
                next.kind == BlockKind::SubagentStep
                    && next.subagent_call_id == first.subagent_call_id
            });
            if condensable.len() >= 2 && next_continues_run {
                groups.push(ToolBlockDisplayGroup {
                    members: condensable.clone(),
                    display: condense_child_tool_run(&condensable),
                });
                for failure in run {
                    if !is_condensable_child_tool(failure) {
                        groups.push(ToolBlockDisplayGroup {
                            members: vec![failure.clone()],
                            display: DisplayBlock::from(failure.clone()),
                        });
                    }
                }
                index += run_len;
                continue;
            }
        }

        if !is_groupable(first) {
            groups.push(ToolBlockDisplayGroup {
                members: vec![first.clone()],
                display: DisplayBlock::from(first.clone()),
            });
            index += 1;
            continue;
        }

        let mut run_len = 1;
        while index + run_len < blocks.len() {
            let candidate = &blocks[index + run_len];
            if !is_groupable(candidate) || !same_run(first, candidate) {
                break;
            }
            run_len += 1;
        }
        let run = &blocks[index..index + run_len];

        // A run with any call still executing accumulates as one group — mixed
        // settled/running statuses must not fragment the batch mid-flight. Only a fully settled
        // run partitions by outcome (collapsed successes, itemized failures).
        let running = run
            .iter()
            .any(|block| block.status == Some(ToolStatus::Running));
        if running && run.len() > 1 {
            groups.push(ToolBlockDisplayGroup {
                members: run.to_vec(),
                display: aggregate_live_tool_blocks(run),
            });
        } else {
            groups.extend(partition_run_by_status(run));
        }
        index += run_len;
    }
    groups
}

fn is_groupable(block: &Block) -> bool {
    (block.kind == BlockKind::Tool || block.kind == BlockKind::SubagentTool)
        && block.tool_group.is_some()
        && block.expanded != Some(true)
        && (block.status == Some(ToolStatus::Running)
            || block.status == Some(ToolStatus::Error)
            || (block.status == Some(ToolStatus::Done) && block.result.is_none()))
}

fn same_run(first: &Block, candidate: &Block) -> bool {
    candidate.kind == first.kind
        && candidate.depth == first.depth
        && candidate.live == first.live
        // Copy derives from the tool name, so name equality implies equal copy.
        && candidate.tool_name == first.tool_name
}

/// Splits one run into per-status groups, ordered by each status's first call. eve's
/// `partitionRunByStatus`.
fn partition_run_by_status(run: &[Block]) -> Vec<ToolBlockDisplayGroup> {
    let mut partitions: Vec<(Option<ToolStatus>, Vec<Block>)> = Vec::new();
    for block in run {
        match partitions
            .iter_mut()
            .find(|(status, _)| *status == block.status)
        {
            Some((_, members)) => members.push(block.clone()),
            None => partitions.push((block.status, vec![block.clone()])),
        }
    }

    partitions
        .into_iter()
        .map(|(_, members)| {
            let display = if members.len() == 1 {
                DisplayBlock::from(members[0].clone())
            } else if members[0].status == Some(ToolStatus::Done) {
                collapse_settled_tool_blocks(&members)
            } else {
                aggregate_tool_blocks(&members)
            };
            ToolBlockDisplayGroup { members, display }
        })
        .collect()
}

/// A live subagent section shows only its most recently active child row; everything earlier
/// collapses into a single `… (N more)` line under the header. The completed section's counted
/// footnote carries the full story. eve's `maxVisibleSubagentRunChildren`.
pub const MAX_VISIBLE_SUBAGENT_RUN_CHILDREN: usize = 1;

/// An ordinary captured write. In-place log status blocks (the dev rebuild cycle) carry an id
/// and must never merge into a run. eve's `isGroupableLogWrite`.
fn is_groupable_log_write(block: &Block) -> bool {
    block.kind == BlockKind::Log && block.id.is_none()
}

/// The (source, visibility) identity a write merges under. eve's `logBucketKey`.
fn log_bucket_key(block: &Block) -> String {
    format!(
        "{}\u{0}{}",
        block.title.as_deref().unwrap_or(""),
        block.log_visibility.map(log_visibility_str).unwrap_or("")
    )
}

fn log_visibility_str(visibility: LogVisibility) -> &'static str {
    match visibility {
        LogVisibility::StderrOnly => "stderr-only",
        LogVisibility::AllOnly => "all-only",
    }
}

/// Coalesces captured writes into one section per (source, visibility) bucket, so a stream
/// renders as a single `○ stderr` section instead of one per write. eve's `coalesceLogWrites`.
fn coalesce_log_writes(run: &[Block]) -> Vec<ToolBlockDisplayGroup> {
    let mut order: Vec<String> = Vec::new();
    let mut buckets: HashMap<String, Vec<Block>> = HashMap::new();
    for block in run {
        let key = log_bucket_key(block);
        let bucket = buckets.entry(key.clone()).or_insert_with(|| {
            order.push(key.clone());
            Vec::new()
        });
        bucket.push(block.clone());
    }
    order
        .into_iter()
        .map(|key| coalesce_log_bucket(buckets.remove(&key).expect("key was just inserted")))
        .collect()
}

/// One already-bucketed stream's merged group: the newest write, counted. eve's
/// `coalesceLogBucket`.
fn coalesce_log_bucket(members: Vec<Block>) -> ToolBlockDisplayGroup {
    if members.len() == 1 {
        let only = members[0].clone();
        return ToolBlockDisplayGroup {
            members,
            display: DisplayBlock::from(only),
        };
    }
    let newest = members.last().expect("more than one member here").clone();
    let live = members.iter().any(|member| member.live != Some(false));
    // Conditionally setting `title`/`logVisibility` only when `newest` carries them (eve's
    // `if (newest.title !== undefined) display.title = newest.title;`) is a no-op here: `Block`
    // defaults both to `None`, so copying them unconditionally lands the same value either way.
    let mut display = DisplayBlock::from(Block {
        kind: BlockKind::Log,
        live: Some(live),
        body: Some(newest.body.clone().unwrap_or_default()),
        title: newest.title.clone(),
        log_visibility: newest.log_visibility,
        ..Default::default()
    });
    display.elided = Some(members.len() - 1);
    ToolBlockDisplayGroup { members, display }
}

/// Block kinds that may splice into a subagent run (captured output, stream errors, notices)
/// without belonging to it. They pass through and re-emit after the sections they interrupted
/// instead of splitting a run into headerless fragments. eve's `RUN_PASS_THROUGH_KINDS`.
const RUN_PASS_THROUGH_KINDS: [BlockKind; 5] = [
    BlockKind::Log,
    BlockKind::Sandbox,
    BlockKind::Error,
    BlockKind::Warning,
    BlockKind::Notice,
];

fn is_run_pass_through(kind: BlockKind) -> bool {
    RUN_PASS_THROUGH_KINDS.contains(&kind)
}

/// Unscrambles a run of interleaved subagent calls — any names — into individual sections: each
/// call keeps its own header (ordinal subtitles tell parallel same-named calls apart) followed
/// by its own newest-window of child rows. eve's `collectSubagentRun`.
fn collect_subagent_run(
    blocks: &[Block],
    start: usize,
    log_anchors: Option<&HashMap<usize, ToolBlockDisplayGroup>>,
) -> (usize, Vec<ToolBlockDisplayGroup>) {
    let first = &blocks[start];
    let first_call_id = first
        .subagent_call_id
        .clone()
        .expect("caller checked subagent_call_id is Some");

    let mut headers: Vec<Block> = vec![first.clone()];
    let mut children_by_call: HashMap<String, Vec<Block>> = HashMap::new();
    children_by_call.insert(first_call_id, Vec::new());
    let mut pass_through: Vec<(usize, Block)> = Vec::new();
    let mut consumed = 1usize;

    while start + consumed < blocks.len() {
        let candidate = &blocks[start + consumed];
        if is_run_pass_through(candidate.kind) {
            pass_through.push((start + consumed, candidate.clone()));
            consumed += 1;
            continue;
        }
        if candidate.kind == BlockKind::Subagent {
            let Some(call_id) = candidate.subagent_call_id.clone() else {
                break;
            };
            if children_by_call.contains_key(&call_id) {
                break;
            }
            headers.push(candidate.clone());
            children_by_call.insert(call_id, Vec::new());
            consumed += 1;
            continue;
        }
        let children = match &candidate.subagent_call_id {
            None => None,
            Some(call_id) => children_by_call.get_mut(call_id),
        };
        match children {
            None => break,
            Some(children) => {
                children.push(candidate.clone());
                consumed += 1;
            }
        }
    }
    // Trailing pass-through blocks did not interrupt anything — hand them back to the main loop
    // so they keep their position after the run.
    while let Some(&(last_index, _)) = pass_through.last() {
        if last_index != start + consumed - 1 {
            break;
        }
        pass_through.pop();
        consumed -= 1;
    }

    let mut groups: Vec<ToolBlockDisplayGroup> = Vec::new();
    for header in &headers {
        let call_id = header
            .subagent_call_id
            .clone()
            .expect("headers all carry subagent_call_id");
        let children = children_by_call.get(&call_id).cloned().unwrap_or_default();
        // A section stays live while its own header or any of its children still streams;
        // sibling calls settle independently.
        let live =
            header.live != Some(false) || children.iter().any(|child| child.live != Some(false));
        let mut header_display = DisplayBlock::from(header.clone());
        header_display.live = Some(live);

        // A completed call collapses whole: the header reports Done and the children fold into
        // one counted footnote on the closing corner (the parent's own reply carries the
        // conclusion). Members still ride the groups so they commit and clear by identity.
        if header.status == Some(ToolStatus::Done) {
            let summary = condensed_child_summary(&children);
            groups.push(ToolBlockDisplayGroup {
                members: vec![header.clone()],
                display: header_display,
            });
            let body = match summary {
                Some(summary) => format!("Done. {summary}"),
                None => "Done".to_string(),
            };
            groups.push(ToolBlockDisplayGroup {
                members: children,
                display: DisplayBlock::from(Block {
                    kind: BlockKind::SubagentClose,
                    subagent_call_id: Some(call_id),
                    live: Some(live),
                    body: Some(body),
                    ..Default::default()
                }),
            });
            continue;
        }

        groups.push(ToolBlockDisplayGroup {
            members: vec![header.clone()],
            display: header_display,
        });

        // Group the full child list first — so a condensed row counts every call it stands for
        // — then order MRU-down: each group sorts by its newest member, so the latest activity
        // sits nearest the live edge and an accumulating batch sinks as it receives calls. The
        // window keeps the most recent display rows; dropped groups' blocks stay members (they
        // must still commit and clear by identity) but collapse into one display-only
        // `… (N more)` row that counts raw events, not display rows.
        let mut child_groups =
            group_tool_blocks_for_display(&children, GroupToolBlocksOptions::default());
        child_groups.sort_by_key(group_recency);
        let dropped_count = child_groups
            .len()
            .saturating_sub(MAX_VISIBLE_SUBAGENT_RUN_CHILDREN);
        let dropped: Vec<ToolBlockDisplayGroup> = child_groups.drain(0..dropped_count).collect();
        let kept = child_groups;
        let elided_members: Vec<Block> = dropped
            .into_iter()
            .flat_map(|group| group.members)
            .collect();
        if !elided_members.is_empty() {
            let mut display = DisplayBlock::from(Block {
                kind: BlockKind::SubagentStep,
                depth: Some(1),
                live: Some(live),
                ..Default::default()
            });
            display.elided = Some(elided_members.len());
            groups.push(ToolBlockDisplayGroup {
                members: elided_members.clone(),
                display,
            });
        }
        // The rail closes on the newest child instead of a bare corner row: the last kept
        // group's display carries the corner.
        if let Some((last, rest)) = kept.split_last() {
            groups.extend(rest.iter().cloned());
            groups.push(ToolBlockDisplayGroup {
                members: last.members.clone(),
                display: DisplayBlock {
                    closes_rail: Some(true),
                    ..last.display.clone()
                },
            });
        }
    }
    // Interrupting pass-through blocks render after the sections they spliced into. In window
    // mode a spliced log write emits only if it is its bucket's anchor (the merged section);
    // earlier members ride that group instead.
    for (original_index, block) in pass_through {
        if let Some(anchors) = log_anchors
            && is_groupable_log_write(&block)
        {
            if let Some(group) = anchors.get(&original_index) {
                groups.push(group.clone());
            }
            continue;
        }
        groups.push(ToolBlockDisplayGroup {
            members: vec![block.clone()],
            display: DisplayBlock::from(block),
        });
    }
    (consumed, groups)
}

fn aggregate_tool_blocks(members: &[Block]) -> DisplayBlock {
    let first = &members[0];
    let group = first
        .tool_group
        .clone()
        .expect("groupable blocks carry a tool_group");
    let count = members.len();
    let noun = if count == 1 {
        &group.singular_noun
    } else {
        &group.plural_noun
    };
    let block = Block {
        id: None,
        result: None,
        title: Some(format!("{} {count} {noun}", group.verb)),
        ..first.clone()
    };
    let mut display = DisplayBlock::from(block);
    display.tool_group_items = Some(newest_first_items(members));
    display
}

/// The accumulating form of an in-flight batch: one counted header whose items list every
/// announced call, newest first, so fresh calls surface at the top of the rail while earlier
/// ones slide toward the elision line. eve's `aggregateLiveToolBlocks`.
fn aggregate_live_tool_blocks(members: &[Block]) -> DisplayBlock {
    let mut display = aggregate_tool_blocks(members);
    display.status = Some(ToolStatus::Running);
    display.live = Some(true);
    display
}

/// The settled form of a successful batch: the counted header alone, past tense, with the item
/// rail dropped — completed activity compresses to one line in the transcript. eve's
/// `collapseSettledToolBlocks`.
fn collapse_settled_tool_blocks(members: &[Block]) -> DisplayBlock {
    let first = &members[0];
    let group = first
        .tool_group
        .clone()
        .expect("groupable blocks carry a tool_group");
    let count = members.len();
    let noun = if count == 1 {
        &group.singular_noun
    } else {
        &group.plural_noun
    };
    DisplayBlock::from(Block {
        id: None,
        result: None,
        title: Some(format!("{} {count} {noun}", group.verb)),
        done_title: Some(format!("{} {count} {noun}", group.past_verb)),
        ..first.clone()
    })
}

/// A settled child tool can fold into the multi-kind condensed row once a message follows it.
/// Failures stay itemized — an error must not vanish into a count. eve's
/// `isCondensableChildTool`.
fn is_condensable_child_tool(block: &Block) -> bool {
    block.kind == BlockKind::SubagentTool
        && block.status == Some(ToolStatus::Done)
        && block.expanded != Some(true)
}

/// A failed child call: rides a condensable run but keeps its own row. eve's
/// `isItemizedChildFailure`.
fn is_itemized_child_failure(block: &Block) -> bool {
    block.kind == BlockKind::SubagentTool
        && block.status == Some(ToolStatus::Error)
        && block.expanded != Some(true)
}

/// The (past verb, noun) copy one condensed-count entry renders with. eve's
/// `CondensedKindCopy`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct CondensedKindCopy {
    past_verb: String,
    singular_noun: String,
    plural_noun: String,
}

/// How many tool kinds the condensed row names before "and more". eve's `maxCondensedKinds`.
const MAX_CONDENSED_KINDS: usize = 3;

/// The counted multi-kind summary of a settled child-tool run: `Ran 17 commands, Read 10 files,
/// Wrote 6 files, and more`. eve's `condensedRunTitle`.
fn condensed_run_title(run: &[Block]) -> String {
    let mut order: Vec<String> = Vec::new();
    let mut counts: HashMap<String, (CondensedKindCopy, usize)> = HashMap::new();
    for block in run {
        let copy = condensed_kind_copy(block);
        let key = format!("{} {}", copy.past_verb, copy.plural_noun);
        match counts.get_mut(&key) {
            Some(entry) => entry.1 += 1,
            None => {
                order.push(key.clone());
                counts.insert(key, (copy, 1));
            }
        }
    }

    let mut ranked: Vec<(CondensedKindCopy, usize)> = order
        .into_iter()
        .map(|key| counts.remove(&key).expect("key was just inserted"))
        .collect();
    // Stable sort descending by count — ties keep insertion order, matching JS's stable
    // `Array.prototype.sort`.
    ranked.sort_by_key(|(_, count)| Reverse(*count));

    let named: Vec<String> = ranked
        .iter()
        .take(MAX_CONDENSED_KINDS)
        .map(|(copy, count)| {
            let noun = if *count == 1 {
                &copy.singular_noun
            } else {
                &copy.plural_noun
            };
            format!("{} {count} {noun}", copy.past_verb)
        })
        .collect();
    if ranked.len() > MAX_CONDENSED_KINDS {
        format!("{}, and more", named.join(", "))
    } else {
        named.join(", ")
    }
}

/// The whole activity footnote of a completed section: counted settled work plus a failure
/// count — an error may fold into the collapsed form, but it must never vanish from it. `None`
/// when the child ran no tools. eve's `condensedChildSummary`.
fn condensed_child_summary(children: &[Block]) -> Option<String> {
    let tools: Vec<&Block> = children
        .iter()
        .filter(|block| block.kind == BlockKind::SubagentTool)
        .collect();
    if tools.is_empty() {
        return None;
    }
    let settled: Vec<Block> = tools
        .iter()
        .filter(|block| block.status == Some(ToolStatus::Done))
        .map(|block| (*block).clone())
        .collect();
    let failed = tools
        .iter()
        .filter(|block| block.status == Some(ToolStatus::Error))
        .count();
    let mut parts: Vec<String> = Vec::new();
    if !settled.is_empty() {
        parts.push(condensed_run_title(&settled));
    }
    if failed > 0 {
        parts.push(format!("{failed} failed"));
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(", "))
    }
}

/// Folds one settled child-tool run into a single counted row. eve's `condenseChildToolRun`.
fn condense_child_tool_run(run: &[Block]) -> DisplayBlock {
    let title = condensed_run_title(run);
    let first = &run[0];
    DisplayBlock::from(Block {
        kind: BlockKind::SubagentTool,
        subagent_call_id: first.subagent_call_id.clone(),
        depth: first.depth,
        live: first.live,
        status: Some(ToolStatus::Done),
        title: Some(title.clone()),
        done_title: Some(title),
        subtitle: Some(String::new()),
        ..Default::default()
    })
}

fn condensed_kind_copy(block: &Block) -> CondensedKindCopy {
    if let Some(group) = &block.tool_group {
        return CondensedKindCopy {
            past_verb: group.past_verb.clone(),
            singular_noun: group.singular_noun.clone(),
            plural_noun: group.plural_noun.clone(),
        };
    }
    if tool_base_name(block.tool_name.as_deref().unwrap_or("")) == "write_file" {
        return CondensedKindCopy {
            past_verb: "Wrote".to_string(),
            singular_noun: "file".to_string(),
            plural_noun: "files".to_string(),
        };
    }
    CondensedKindCopy {
        past_verb: "Made".to_string(),
        singular_noun: "tool call".to_string(),
        plural_noun: "tool calls".to_string(),
    }
}

/// A block's activity stamp; unstamped (test-built) blocks all tie at 0. eve's `updateRecency`.
fn update_recency(block: &Block) -> i64 {
    block.update_seq.map_or(0, |seq| seq as i64)
}

/// A group's activity stamp: the newest of its members', or `-1` for an (impossible) empty
/// group. eve's inline `recency` closure in `collectSubagentRun`.
fn group_recency(group: &ToolBlockDisplayGroup) -> i64 {
    group.members.iter().map(update_recency).fold(-1, i64::max)
}

/// Most recently active call first: the rail reads bottom-up, like changes arriving. Activity
/// stamps put a just-settled parallel call ahead of a later-announced one still idle. eve's
/// `newestFirstItems`.
fn newest_first_items(members: &[Block]) -> Vec<ToolGroupItem> {
    let mut indexed: Vec<(usize, &Block)> = members.iter().enumerate().collect();
    indexed.sort_by_key(|&(position, block)| Reverse((update_recency(block), position)));
    indexed
        .into_iter()
        .map(|(_, member)| {
            let text = member
                .tool_group
                .as_ref()
                .expect("grouped members carry a tool_group")
                .item
                .clone();
            let mut item = ToolGroupItem { text, result: None };
            // Failed calls keep their individual error summaries visible per row.
            if member.status == Some(ToolStatus::Error) {
                item.result = member.result.clone();
            }
            item
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool_presentation::ToolGroupPresentation;

    fn fetch_block(id: &str, item: &str, status: ToolStatus, result: Option<&str>) -> Block {
        fetch_block_with_live(id, item, status, result, None)
    }

    fn fetch_block_with_live(
        id: &str,
        item: &str,
        status: ToolStatus,
        result: Option<&str>,
        live: Option<bool>,
    ) -> Block {
        Block {
            kind: BlockKind::Tool,
            id: Some(id.to_string()),
            live: Some(live.unwrap_or(status == ToolStatus::Running)),
            status: Some(status),
            title: Some(format!("Fetch {item}")),
            tool_group: Some(ToolGroupPresentation {
                verb: "Fetch".to_string(),
                past_verb: "Fetched".to_string(),
                singular_noun: "URL".to_string(),
                plural_noun: "URLs".to_string(),
                item: item.to_string(),
            }),
            result: result.map(str::to_string),
            ..Default::default()
        }
    }

    fn subagent_header(call_id: &str, name: &str) -> Block {
        Block {
            kind: BlockKind::Subagent,
            id: Some(format!("subagent:{call_id}:header")),
            subagent_call_id: Some(call_id.to_string()),
            title: Some(name.to_string()),
            live: Some(false),
            ..Default::default()
        }
    }

    fn subagent_step(call_id: &str, body: &str) -> Block {
        subagent_step_live(call_id, body, false)
    }

    fn subagent_step_live(call_id: &str, body: &str, live: bool) -> Block {
        Block {
            kind: BlockKind::SubagentStep,
            id: Some(format!("subagent:{call_id}:step:0")),
            subagent_call_id: Some(call_id.to_string()),
            depth: Some(1),
            body: Some(body.to_string()),
            live: Some(live),
            ..Default::default()
        }
    }

    fn child_tool(id: &str, tool_name: &str, verb: (&str, &str), noun: (&str, &str)) -> Block {
        Block {
            kind: BlockKind::SubagentTool,
            id: Some(id.to_string()),
            subagent_call_id: Some("c1".to_string()),
            depth: Some(1),
            live: Some(false),
            status: Some(ToolStatus::Done),
            tool_name: Some(tool_name.to_string()),
            title: Some(format!("{} x", verb.0)),
            tool_group: Some(ToolGroupPresentation {
                verb: verb.0.to_string(),
                past_verb: verb.1.to_string(),
                singular_noun: noun.0.to_string(),
                plural_noun: noun.1.to_string(),
                item: "x".to_string(),
            }),
            ..Default::default()
        }
    }

    fn group(blocks: &[Block]) -> Vec<ToolBlockDisplayGroup> {
        group_tool_blocks_for_display(blocks, GroupToolBlocksOptions::default())
    }

    #[test]
    fn collapses_a_settled_run_to_one_counted_past_tense_header_without_items() {
        let first = fetch_block("one", "https://one.example", ToolStatus::Done, None);
        let second = fetch_block("two", "https://two.example", ToolStatus::Done, None);
        let groups = group(&[first.clone(), second.clone()]);

        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].members, vec![first, second]);
        assert_eq!(groups[0].display.id, None);
        assert_eq!(groups[0].display.title.as_deref(), Some("Fetch 2 URLs"));
        assert_eq!(
            groups[0].display.done_title.as_deref(),
            Some("Fetched 2 URLs")
        );
        assert_eq!(groups[0].display.tool_group_items, None);
    }

    #[test]
    fn accumulates_a_live_run_into_one_group_with_items_listed_newest_first() {
        // The renderer's cohort liveness keeps every member of an in-flight batch live, settled
        // or not — mirrored here so mixed statuses share one run.
        let settled = fetch_block_with_live(
            "one",
            "https://one.example",
            ToolStatus::Done,
            None,
            Some(true),
        );
        let running = fetch_block("two", "https://two.example", ToolStatus::Running, None);
        let newest = fetch_block("three", "https://three.example", ToolStatus::Running, None);
        let groups = group(&[settled.clone(), running.clone(), newest.clone()]);

        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].members, vec![settled, running, newest]);
        assert_eq!(groups[0].display.id, None);
        assert_eq!(groups[0].display.live, Some(true));
        assert_eq!(groups[0].display.status, Some(ToolStatus::Running));
        assert_eq!(groups[0].display.title.as_deref(), Some("Fetch 3 URLs"));
        let items = groups[0]
            .display
            .tool_group_items
            .clone()
            .expect("has items");
        let texts: Vec<&str> = items.iter().map(|item| item.text.as_str()).collect();
        assert_eq!(
            texts,
            vec![
                "https://three.example",
                "https://two.example",
                "https://one.example"
            ]
        );
    }

    #[test]
    fn keeps_calls_separate_when_status_or_intervening_content_differs() {
        let blocks = vec![
            fetch_block("one", "https://one.example", ToolStatus::Done, None),
            Block {
                kind: BlockKind::Assistant,
                body: Some("between".to_string()),
                live: Some(false),
                ..Default::default()
            },
            fetch_block("two", "https://two.example", ToolStatus::Running, None),
        ];

        let lengths: Vec<usize> = group(&blocks).iter().map(|g| g.members.len()).collect();
        assert_eq!(lengths, vec![1, 1, 1]);
    }

    #[test]
    fn partitions_interleaved_successes_and_failures_into_one_group_each() {
        let failed_first = fetch_block(
            "f1",
            "https://a.example",
            ToolStatus::Error,
            Some("status 403"),
        );
        let done_one = fetch_block("d1", "https://b.example", ToolStatus::Done, None);
        let done_two = fetch_block("d2", "https://c.example", ToolStatus::Done, None);
        let failed_second = fetch_block(
            "f2",
            "https://d.example",
            ToolStatus::Error,
            Some("status 429"),
        );
        let done_three = fetch_block("d3", "https://e.example", ToolStatus::Done, None);

        let groups = group(&[
            failed_first.clone(),
            done_one.clone(),
            done_two.clone(),
            failed_second.clone(),
            done_three.clone(),
        ]);

        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].members, vec![failed_first, failed_second]);
        assert_eq!(groups[0].display.title.as_deref(), Some("Fetch 2 URLs"));
        assert_eq!(groups[0].display.status, Some(ToolStatus::Error));
        let items = groups[0]
            .display
            .tool_group_items
            .clone()
            .expect("has items");
        assert_eq!(items[0].text, "https://d.example");
        assert_eq!(items[0].result.as_deref(), Some("status 429"));
        assert_eq!(items[1].text, "https://a.example");
        assert_eq!(items[1].result.as_deref(), Some("status 403"));

        assert_eq!(groups[1].members, vec![done_one, done_two, done_three]);
        assert_eq!(groups[1].display.title.as_deref(), Some("Fetch 3 URLs"));
        assert_eq!(
            groups[1].display.done_title.as_deref(),
            Some("Fetched 3 URLs")
        );
        assert_eq!(groups[1].display.status, Some(ToolStatus::Done));
        assert_eq!(groups[1].display.tool_group_items, None);
    }

    #[test]
    fn keeps_a_lone_failure_as_its_own_block_with_the_original_result_line() {
        let done = fetch_block("d1", "https://a.example", ToolStatus::Done, None);
        let failed = fetch_block(
            "f1",
            "https://b.example",
            ToolStatus::Error,
            Some("status 404"),
        );

        let groups = group(&[done.clone(), failed.clone()]);

        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].display, DisplayBlock::from(done));
        assert_eq!(groups[1].display, DisplayBlock::from(failed));
        assert_eq!(groups[1].display.result.as_deref(), Some("status 404"));
    }

    #[test]
    fn condenses_a_settled_child_tool_run_into_one_counted_row_once_a_message_follows() {
        let run = vec![
            child_tool("b1", "bash", ("Run", "Ran"), ("command", "commands")),
            child_tool("r1", "read_file", ("Read", "Read"), ("file", "files")),
            Block {
                kind: BlockKind::SubagentTool,
                id: Some("w1".to_string()),
                subagent_call_id: Some("c1".to_string()),
                depth: Some(1),
                live: Some(false),
                status: Some(ToolStatus::Done),
                tool_name: Some("write_file".to_string()),
                title: Some("Write /a".to_string()),
                ..Default::default()
            },
            Block {
                kind: BlockKind::SubagentTool,
                id: Some("s1".to_string()),
                subagent_call_id: Some("c1".to_string()),
                depth: Some(1),
                live: Some(false),
                status: Some(ToolStatus::Done),
                tool_name: Some("web_search".to_string()),
                title: Some("Search x".to_string()),
                tool_group: Some(ToolGroupPresentation {
                    verb: "Search".to_string(),
                    past_verb: "Searched".to_string(),
                    singular_noun: "query".to_string(),
                    plural_noun: "queries".to_string(),
                    item: "x".to_string(),
                }),
                ..Default::default()
            },
        ];
        let step = Block {
            kind: BlockKind::SubagentStep,
            id: Some("m1".to_string()),
            subagent_call_id: Some("c1".to_string()),
            depth: Some(1),
            live: Some(false),
            body: Some("Here is what I found.".to_string()),
            ..Default::default()
        };

        let mut input = vec![subagent_header("c1", "researcher")];
        input.extend(run.iter().cloned());
        input.push(step.clone());
        let groups = group(&input);

        // header, the condensed run elided behind the stand-in, then the message (the newest
        // row) closing the rail.
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[1].members, run);
        assert_eq!(groups[1].display.kind, BlockKind::SubagentStep);
        assert_eq!(groups[1].display.elided, Some(4));
        assert_eq!(groups[2].members, vec![step.clone()]);
        assert_eq!(
            groups[2].display,
            DisplayBlock {
                closes_rail: Some(true),
                ..DisplayBlock::from(step)
            }
        );
    }

    #[test]
    fn leaves_a_settled_child_tool_run_itemized_when_no_message_follows() {
        let tool = |id: &str| child_tool(id, "bash", ("Run", "Ran"), ("command", "commands"));
        let groups = group(&[subagent_header("c1", "researcher"), tool("b1"), tool("b2")]);

        // Falls back to the ordinary per-kind aggregation, items intact.
        assert_eq!(groups[1].display.title.as_deref(), Some("Run 2 commands"));
    }

    #[test]
    fn keeps_interleaved_different_named_subagent_calls_as_whole_sections() {
        let ha = subagent_header("ca", "researcher");
        let hb = subagent_header("cb", "reviewer");
        let a1 = Block {
            id: Some("ca:1".to_string()),
            ..subagent_step("ca", "finding one")
        };
        let b1 = Block {
            id: Some("cb:1".to_string()),
            ..subagent_step("cb", "critique one")
        };
        let a2 = Block {
            id: Some("ca:2".to_string()),
            ..subagent_step("ca", "finding two")
        };

        // Parallel different subagents interleave; neither may fragment the other into
        // headerless children.
        let groups = group(&[ha.clone(), hb.clone(), a1, b1.clone(), a2.clone()]);

        let displays: Vec<DisplayBlock> = groups.iter().map(|g| g.display.clone()).collect();
        assert_eq!(
            displays,
            vec![
                DisplayBlock::from(ha),
                DisplayBlock {
                    kind: BlockKind::SubagentStep,
                    depth: Some(1),
                    live: Some(false),
                    elided: Some(1),
                    ..Default::default()
                },
                DisplayBlock {
                    closes_rail: Some(true),
                    ..DisplayBlock::from(a2)
                },
                DisplayBlock::from(hb),
                DisplayBlock {
                    closes_rail: Some(true),
                    ..DisplayBlock::from(b1)
                },
            ]
        );
    }

    #[test]
    fn does_not_condense_a_run_against_a_sibling_sections_message() {
        let tool = |id: &str| child_tool(id, "bash", ("Run", "Ran"), ("command", "commands"));
        let tool_a = Block {
            subagent_call_id: Some("ca".to_string()),
            ..tool("a")
        };
        let tool_b = Block {
            subagent_call_id: Some("ca".to_string()),
            ..tool("b")
        };
        let foreign_step = Block {
            kind: BlockKind::SubagentStep,
            id: Some("cb:1".to_string()),
            subagent_call_id: Some("cb".to_string()),
            depth: Some(1),
            live: Some(false),
            body: Some("sibling's message".to_string()),
            ..Default::default()
        };

        // Headerless layout (worst case): the foreign message directly follows the run but
        // belongs to another call — no condensation.
        let groups = group(&[tool_a, tool_b, foreign_step]);

        assert_eq!(groups[0].display.title.as_deref(), Some("Run 2 commands"));
        assert!(
            !groups[0]
                .display
                .title
                .as_deref()
                .unwrap_or_default()
                .contains("Ran")
        );
    }

    #[test]
    fn passes_captured_log_blocks_through_a_subagent_run_without_splitting_it() {
        let header = subagent_header("c1", "researcher");
        let s1 = Block {
            id: Some("c1:s1".to_string()),
            ..subagent_step("c1", "finding one")
        };
        let stderr = Block {
            kind: BlockKind::Log,
            title: Some("stderr".to_string()),
            body: Some("tool execution failed".to_string()),
            live: Some(false),
            ..Default::default()
        };
        let s2 = Block {
            id: Some("c2:s2".to_string()),
            subagent_call_id: Some("c2".to_string()),
            ..subagent_step("c2", "other call")
        };

        // The stderr write spliced itself between the run's children; the section must stay
        // whole, with the log re-emitted after it.
        let groups = group(&[header, stderr, s1, subagent_header("c2", "researcher"), s2]);

        let kinds: Vec<BlockKind> = groups.iter().map(|g| g.display.kind).collect();
        assert_eq!(
            kinds,
            vec![
                BlockKind::Subagent,
                BlockKind::SubagentStep,
                BlockKind::Subagent,
                BlockKind::SubagentStep,
                BlockKind::Log,
            ]
        );
    }

    #[test]
    fn hands_trailing_logs_back_to_the_main_loop_after_a_run() {
        let header = subagent_header("c1", "researcher");
        let step = subagent_step("c1", "finding");
        let stderr = Block {
            kind: BlockKind::Log,
            title: Some("stderr".to_string()),
            body: Some("late failure".to_string()),
            live: Some(false),
            ..Default::default()
        };

        let groups = group(&[header, step, stderr]);

        let kinds: Vec<BlockKind> = groups.iter().map(|g| g.display.kind).collect();
        assert_eq!(
            kinds,
            vec![BlockKind::Subagent, BlockKind::SubagentStep, BlockKind::Log]
        );
    }

    #[test]
    fn keeps_interleaved_same_subagent_calls_as_separate_sections_with_rebucketed_children() {
        let h1 = subagent_header("c1", "echo-marker");
        let s1 = subagent_step("c1", "token one");
        let h2 = subagent_header("c2", "echo-marker");
        let s2 = subagent_step("c2", "token two");
        let h3 = subagent_header("c3", "echo-marker");
        let s3 = subagent_step("c3", "token three");

        // Children arrive interleaved; each call's section reassembles its own.
        let groups = group(&[
            h1.clone(),
            h2.clone(),
            h3.clone(),
            s1.clone(),
            s2.clone(),
            s3.clone(),
        ]);

        let displays: Vec<DisplayBlock> = groups.iter().map(|g| g.display.clone()).collect();
        assert_eq!(
            displays,
            vec![
                DisplayBlock::from(h1),
                DisplayBlock {
                    closes_rail: Some(true),
                    ..DisplayBlock::from(s1)
                },
                DisplayBlock::from(h2),
                DisplayBlock {
                    closes_rail: Some(true),
                    ..DisplayBlock::from(s2)
                },
                DisplayBlock::from(h3),
                DisplayBlock {
                    closes_rail: Some(true),
                    ..DisplayBlock::from(s3)
                },
            ]
        );
    }

    #[test]
    fn keeps_a_section_live_while_its_own_children_stream_independent_of_siblings() {
        let settled_header = Block {
            live: Some(false),
            ..subagent_header("c1", "echo-marker")
        };
        let live_child_header = Block {
            live: Some(false),
            ..subagent_header("c2", "echo-marker")
        };
        let groups = group(&[
            settled_header,
            subagent_step("c1", "token one"),
            live_child_header,
            subagent_step_live("c2", "token two", true),
        ]);

        assert_eq!(groups[0].display.live, Some(false));
        assert_eq!(groups[2].display.live, Some(true));
    }

    #[test]
    fn keeps_the_run_live_while_a_header_still_is_even_after_every_child_settles() {
        let groups = group(&[
            Block {
                live: Some(true),
                ..subagent_header("c1", "echo-marker")
            },
            subagent_step("c1", "token one"),
            Block {
                live: Some(true),
                ..subagent_header("c2", "echo-marker")
            },
            subagent_step("c2", "token two"),
        ]);

        assert_eq!(groups[0].display.live, Some(true));
    }

    #[test]
    fn windows_each_section_to_its_newest_children_independently() {
        let mut blocks = vec![subagent_header("c1", "echo-marker")];
        let mut first: Vec<Block> = Vec::new();
        for index in 1..=(MAX_VISIBLE_SUBAGENT_RUN_CHILDREN + 3) {
            let step = Block {
                id: Some(format!("c1:step:{index}")),
                ..subagent_step("c1", &format!("one {index}"))
            };
            blocks.push(step.clone());
            first.push(step);
        }
        blocks.push(subagent_header("c2", "echo-marker"));
        blocks.push(subagent_step("c2", "two 1"));

        let groups = group(&blocks);

        // First section: header, one elision stand-in, then its newest window.
        assert_eq!(groups[1].members, first[0..3]);
        assert_eq!(groups[1].display.kind, BlockKind::SubagentStep);
        assert_eq!(groups[1].display.elided, Some(3));
        let windowed: Vec<DisplayBlock> = groups[2..2 + MAX_VISIBLE_SUBAGENT_RUN_CHILDREN]
            .iter()
            .map(|g| g.display.clone())
            .collect();
        let mut expected: Vec<DisplayBlock> = first[3..first.len() - 1]
            .iter()
            .cloned()
            .map(DisplayBlock::from)
            .collect();
        expected.push(DisplayBlock {
            closes_rail: Some(true),
            ..DisplayBlock::from(first.last().unwrap().clone())
        });
        assert_eq!(windowed, expected);

        // The second section is untouched by the first one's overflow.
        let second_header = groups
            .iter()
            .position(|g| {
                g.display.kind == BlockKind::Subagent
                    && g.display.subagent_call_id.as_deref() == Some("c2")
            })
            .expect("second header present");
        assert_eq!(
            groups[second_header + 1].display.body.as_deref(),
            Some("two 1")
        );
    }

    #[test]
    fn caps_a_single_calls_long_child_list_too() {
        let header = subagent_header("c1", "researcher");
        let steps: Vec<Block> = (0..MAX_VISIBLE_SUBAGENT_RUN_CHILDREN + 2)
            .map(|index| Block {
                id: Some(format!("subagent:c1:step:{index}")),
                ..subagent_step("c1", &format!("finding {}", index + 1))
            })
            .collect();

        let mut input = vec![header];
        input.extend(steps.iter().cloned());
        let groups = group(&input);

        assert_eq!(groups[1].display.elided, Some(2));
        assert_eq!(groups[1].members, steps[0..2]);
        let rest: Vec<DisplayBlock> = groups[2..].iter().map(|g| g.display.clone()).collect();
        let mut expected: Vec<DisplayBlock> = steps[2..steps.len() - 1]
            .iter()
            .cloned()
            .map(DisplayBlock::from)
            .collect();
        expected.push(DisplayBlock {
            closes_rail: Some(true),
            ..DisplayBlock::from(steps.last().unwrap().clone())
        });
        assert_eq!(rest, expected);
    }

    #[test]
    fn does_not_elide_a_run_at_or_under_the_visible_cap() {
        let header = subagent_header("c1", "researcher");
        let steps: Vec<Block> = (0..MAX_VISIBLE_SUBAGENT_RUN_CHILDREN)
            .map(|index| Block {
                id: Some(format!("subagent:c1:step:{index}")),
                ..subagent_step("c1", &format!("finding {}", index + 1))
            })
            .collect();

        let mut input = vec![header];
        input.extend(steps);
        let groups = group(&input);

        assert_eq!(groups.len(), 1 + MAX_VISIBLE_SUBAGENT_RUN_CHILDREN);
        assert!(groups.iter().all(|g| g.display.elided.is_none()));
    }

    #[test]
    fn does_not_merge_sections_of_differently_named_subagents() {
        let groups = group(&[
            subagent_header("c1", "echo-marker"),
            subagent_step("c1", "token one"),
            subagent_header("c2", "researcher"),
            subagent_step("c2", "finding"),
        ]);

        let sections: Vec<&ToolBlockDisplayGroup> = groups
            .iter()
            .filter(|g| g.display.kind != BlockKind::SubagentClose)
            .collect();
        let labels: Vec<String> = sections
            .iter()
            .map(|g| {
                g.display
                    .title
                    .clone()
                    .or_else(|| g.display.body.clone())
                    .unwrap_or_default()
            })
            .collect();
        assert_eq!(
            labels,
            vec!["echo-marker", "token one", "researcher", "finding"]
        );
        assert_eq!(groups[0].display.subtitle, None);
    }

    #[test]
    fn keeps_a_single_subagent_section_untouched() {
        let header = subagent_header("c1", "researcher");
        let step = subagent_step("c1", "finding");

        let groups = group(&[header.clone(), step.clone()]);

        let displays: Vec<DisplayBlock> = groups.iter().map(|g| g.display.clone()).collect();
        assert_eq!(
            displays,
            vec![
                DisplayBlock::from(header),
                DisplayBlock {
                    closes_rail: Some(true),
                    ..DisplayBlock::from(step)
                },
            ]
        );
    }

    #[test]
    fn coalesces_a_contiguous_run_of_same_source_log_writes_into_one_section() {
        let write = |title: &str, body: &str, live: bool| Block {
            kind: BlockKind::Log,
            title: Some(title.to_string()),
            body: Some(body.to_string()),
            live: Some(live),
            ..Default::default()
        };

        let groups = group(&[
            write("stderr", "warning one\ndetail one", false),
            write("stderr", "warning two", true),
        ]);

        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].members.len(), 2);
        // The merged section shows only the newest write — every stored diagnostic points at
        // the log file, so on-screen history is redundant — and stays live while any write
        // still is.
        assert_eq!(groups[0].display.kind, BlockKind::Log);
        assert_eq!(groups[0].display.title.as_deref(), Some("stderr"));
        assert_eq!(groups[0].display.body.as_deref(), Some("warning two"));
        assert_eq!(groups[0].display.live, Some(true));
        assert_eq!(groups[0].display.elided, Some(1));
    }

    #[test]
    fn buckets_a_log_run_by_source_and_visibility_without_merging_across_them() {
        let concise = Block {
            kind: BlockKind::Log,
            title: Some("stderr".to_string()),
            body: Some("concise one".to_string()),
            log_visibility: Some(LogVisibility::StderrOnly),
            live: Some(false),
            ..Default::default()
        };
        let raw = Block {
            kind: BlockKind::Log,
            title: Some("stderr".to_string()),
            body: Some("raw one".to_string()),
            log_visibility: Some(LogVisibility::AllOnly),
            live: Some(false),
            ..Default::default()
        };
        let concise_two = Block {
            body: Some("concise two".to_string()),
            ..concise.clone()
        };
        let raw_two = Block {
            body: Some("raw two".to_string()),
            ..raw.clone()
        };

        let groups = group(&[concise, raw, concise_two, raw_two]);

        // The concise/raw diagnostic twins each merge with their own kind — a mixed section
        // would double the content under one log filter.
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].display.body.as_deref(), Some("concise two"));
        assert_eq!(groups[0].display.elided, Some(1));
        assert_eq!(
            groups[0].display.log_visibility,
            Some(LogVisibility::StderrOnly)
        );
        assert_eq!(groups[1].display.body.as_deref(), Some("raw two"));
        assert_eq!(groups[1].display.elided, Some(1));
        assert_eq!(
            groups[1].display.log_visibility,
            Some(LogVisibility::AllOnly)
        );
    }

    #[test]
    fn keeps_a_lone_write_and_in_place_log_status_blocks_out_of_coalescing() {
        let lone = Block {
            kind: BlockKind::Log,
            title: Some("stderr".to_string()),
            body: Some(
                (0..15)
                    .map(|i| format!("line {i}"))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ),
            live: Some(false),
            ..Default::default()
        };
        let status = Block {
            kind: BlockKind::Log,
            id: Some("dev-rebuild:1".to_string()),
            title: Some("stdout".to_string()),
            body: Some("3 files changed · rebuilding…".to_string()),
            live: Some(true),
            ..Default::default()
        };
        let write = Block {
            kind: BlockKind::Log,
            title: Some("stdout".to_string()),
            body: Some("ordinary".to_string()),
            live: Some(false),
            ..Default::default()
        };

        // A lone write is never windowed, and the rebuild status row must not absorb (or be
        // absorbed by) neighboring writes. Single-member buckets sit at their own positions.
        let groups = group(&[lone.clone(), status.clone(), write.clone()]);

        let displays: Vec<DisplayBlock> = groups.iter().map(|g| g.display.clone()).collect();
        assert_eq!(
            displays,
            vec![
                DisplayBlock::from(lone),
                DisplayBlock::from(status),
                DisplayBlock::from(write),
            ]
        );
    }

    #[test]
    fn merges_a_sources_writes_across_interleaved_blocks_in_window_mode_only() {
        let write = |body: &str| Block {
            kind: BlockKind::Log,
            title: Some("stderr".to_string()),
            body: Some(body.to_string()),
            live: Some(false),
            ..Default::default()
        };
        let notice = Block {
            kind: BlockKind::Notice,
            body: Some("boundary".to_string()),
            live: Some(false),
            ..Default::default()
        };
        let blocks = vec![write("early failure"), notice, write("late failure")];

        // Window mode: one stream section anchored at the newest write, so everything that
        // happened after the last error displays after it.
        let windowed = group(&blocks);
        let windowed_kinds: Vec<BlockKind> = windowed.iter().map(|g| g.display.kind).collect();
        assert_eq!(windowed_kinds, vec![BlockKind::Notice, BlockKind::Log]);
        assert_eq!(windowed[1].display.body.as_deref(), Some("late failure"));
        assert_eq!(windowed[1].display.elided, Some(1));

        // Runs mode (transcript rebuilds): committed positions stay put.
        let runs = group_tool_blocks_for_display(
            &blocks,
            GroupToolBlocksOptions {
                log_coalescing: LogCoalescing::Runs,
            },
        );
        let runs_kinds: Vec<BlockKind> = runs.iter().map(|g| g.display.kind).collect();
        assert_eq!(
            runs_kinds,
            vec![BlockKind::Log, BlockKind::Notice, BlockKind::Log]
        );
    }

    #[test]
    fn does_not_group_a_settled_call_with_a_still_running_one() {
        let done = fetch_block("d1", "https://a.example", ToolStatus::Done, None);
        let running = fetch_block("r1", "https://b.example", ToolStatus::Running, None);

        let groups = group(&[done.clone(), running.clone()]);
        let members: Vec<Vec<Block>> = groups.iter().map(|g| g.members.clone()).collect();
        assert_eq!(members, vec![vec![done], vec![running]]);
    }
}
