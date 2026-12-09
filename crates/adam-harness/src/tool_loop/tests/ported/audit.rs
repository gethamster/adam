//! The `harness/tool-loop.test.ts` audit: every eve `it(...)` title in that file (208 in the
//! current eve checkout as of 2026-09-26, an `it.each` counted once; re-audited from an earlier
//! 221, itself down from an even-earlier 226 — the file keeps shrinking as eve consolidates
//! `it.each` parametrizations into plain tests and renames titles) and the adam test that covers
//! it. adam test names are eve's titles snake_cased; an `it.each` either loops over its rows in
//! one test or expands into one test per row (`_literal_`/`_html_escaped_`, `_task_mode`, ...).
//!
//! Titles that had no same-named adam test before this audit are ported in this module on the
//! scripted model (eve mocks the AI SDK `ToolLoopAgent`; adam drives the real step through
//! [`ScriptedModel`]), except where an existing module already held the helpers: approval
//! resumes in `approval_resume.rs`, provider `web_search` in `provider_search.rs`, and one
//! normalizer-level case in `provider_tool_history.rs`. Paths below are relative to `crates/`.
//!
//! Not covered (3 of 208): three titles exercise AI SDK or JavaScript internals with no adam
//! counterpart. They are marked in the table. The two task-delivery-policy titles are ported in
//! `task_delivery_policy.rs`. The 2026-09-26 re-audit found three eve titles with no matching
//! citation (`dispatches model selection with the active turn ID when a continuation has no turn
//! input`, `permits fresh reads in the empty-response retry instruction`, `warns the model not to
//! repeat a completed write`); each pointed at a real parity bug (see their table rows and
//! `tool_loop.rs`'s `git log -L`), now ported and fixed. Four other titles had only drifted in
//! wording (a rename or a dropped `it.each` parametrization) and needed no new test.
//!
//! | eve title | adam test |
//! |---|---|
//! | keeps a scheduled task session alive across individual results until all tasks settle | `adam-harness/src/tool_loop/tests/ported/task_delivery_policy.rs` `keeps_a_scheduled_task_session_alive_across_individual_results_until_all_tasks_settle` (harness half) and `adam-session/src/session/input_queue.rs` test of the same name (the `cohort`/`auto` queue half) |
//! | uses one projected history view for step consumers while preserving raw history | `adam-harness/src/tool_loop/tests/ported/audit.rs` `uses_one_projected_history_view_for_step_consumers_while_preserving_raw_history` |
//! | stops before lifecycle callbacks and the model when history projection fails | adapted: adam's `HistoryViewProjector` cannot fail; the session-level projection failure is `adam-test-runtime/tests/session_turn_step_authored.rs` `fails_history_projection_before_authored_delivery_or_runtime_callbacks_run` |
//! | parks when model finishes with stop | `adam-harness/src/tool_loop/tests/ported.rs` `parks_when_model_finishes_with_stop` |
//! | steers an open turn with a new message without repeating the turn preamble | `adam-harness/src/tool_loop/tests/ported/open_turn.rs` `steers_an_open_turn_with_a_new_message_without_repeating_the_turn_preamble` |
//! | omits user messages with no model-visible content | `adam-harness/src/tool_loop/tests/ported.rs` `omits_user_messages_with_no_model_visible_content` |
//! | removes blank text blocks from persisted history before the provider call | `adam-harness/src/tool_loop/tests/ported/audit.rs` `removes_blank_text_blocks_from_persisted_history_before_the_provider_call` |
//! | parks without delivery when a terminal response is only the %s sentinel | `adam-harness/src/tool_loop/tests/ported/audit.rs` `parks_without_delivery_when_a_terminal_response_is_only_the_literal_sentinel`, `parks_without_delivery_when_a_terminal_response_is_only_the_html_escaped_sentinel` |
//! | delivers and persists explanations that quote %s | `adam-harness/src/tool_loop/tests/ported/audit.rs` `delivers_and_persists_explanations_that_quote_the_sentinel` (both spellings) |
//! | keeps executable tools directly available to the model | `adam-harness/src/tool_loop/tests/ported/audit.rs` `keeps_executable_tools_directly_available_to_the_model` |
//! | registers atomic background tool calls before AI SDK execution | `adam-harness/src/tool_loop/tests/ported/background.rs` `registers_atomic_background_tool_calls_before_ai_sdk_execution` |
//! | announces parked agents as user-role content before the user message, outside the system prompt | `adam-harness/src/tool_loop/tests/ported/audit.rs` `announces_parked_agents_as_user_role_content_before_the_user_message_outside_the_system_prompt` |
//! | skips the agents snippet when no handle is parked | `adam-harness/src/tool_loop/tests/ported/audit.rs` `skips_the_agents_snippet_when_no_handle_is_parked` |
//! | keeps a no-input resume provider-valid when a parked handle is announced | `adam-harness/src/tool_loop/tests/ported/audit.rs` `keeps_a_no_input_resume_provider_valid_when_a_parked_handle_is_announced` |
//! | uses dynamic model selection and reasoning (%s) for the model call | `adam-harness/src/tool_loop/tests/ported/dynamic_model.rs` `uses_dynamic_model_selection_and_reasoning_low_for_the_model_call`, `uses_dynamic_model_selection_and_reasoning_provider_default_for_the_model_call`, `uses_dynamic_model_selection_and_reasoning_undefined_for_the_model_call` |
//! | uses session-scoped dynamic model selection for the model call | `adam-harness/src/tool_loop/tests/ported/dynamic_model.rs` `uses_session_scoped_dynamic_model_selection_for_the_model_call` |
//! | keeps the compaction threshold stable and fails when no dynamic selection remains | `adam-harness/src/tool_loop/tests/ported/dynamic_model.rs` `keeps_the_compaction_threshold_stable_and_fails_when_no_dynamic_selection_remains` |
//! | passes projected history and incoming input to turn.started on every turn | `adam-harness/src/tool_loop/tests/ported/dynamic_model.rs` `passes_projected_history_and_incoming_input_to_turn_started_on_every_turn` |
//! | emits a terminal failure when no dynamic model selection is active | `adam-harness/src/tool_loop/tests/ported/dynamic_model.rs` `emits_a_terminal_failure_when_no_dynamic_model_selection_is_active` |
//! | emits a terminal failure when a turn-scoped dynamic model resolver throws | `adam-harness/src/tool_loop/tests/ported/dynamic_model.rs` `emits_a_terminal_failure_when_a_turn_scoped_dynamic_model_resolver_throws` |
//! | dispatches model selection with the active turn ID when a continuation has no turn input | `adam-harness/src/tool_loop/tests/ported/dynamic_model.rs` `dispatches_model_selection_with_the_active_turn_id_when_a_continuation_has_no_turn_input`. New in the current eve checkout; found a parity bug while porting: the dispatch used `emission_state.turn_id` directly, which is still empty on a continuation because `emit_turn_preamble` (the only place that assigns it) is skipped when there is no step input, so the event carried an empty turnId instead of the minted `turn_0` (fixed in `tool_loop.rs` to go through `active_turn_id`, as eve's `activeTurnId` does) |
//! | keeps declared subagent tools visible in delegated sessions | `adam-harness/src/tool_loop/tests/ported/subagents.rs` `keeps_declared_subagent_tools_visible_in_delegated_sessions` |
//! | publishes declared subagent calls from nested sessions | `adam-harness/src/tool_loop/tests/ported/subagents.rs` `publishes_declared_subagent_calls_from_nested_sessions` |
//! | does not park dynamic background subagent calls on the turn | `adam-runtime/src/lifecycles/dynamic_subagent_lifecycle.rs` `does_not_park_dynamic_background_subagent_calls_on_the_turn` |
//! | parks on both batches when one step carries a workflow task and an approval | `adam-harness/src/tool_loop/tests/ported/audit.rs` `parks_on_both_batches_when_one_step_carries_a_workflow_task_and_an_approval` |
//! | forwards the agent reasoning effort to the model call | `adam-harness/src/tool_loop/tests/ported/model_call_options.rs` `forwards_the_agent_reasoning_effort_to_the_model_call` |
//! | accumulates provider-reported token usage and cost across the session | `adam-harness/src/tool_loop/tests/ported.rs` `accumulates_provider_reported_token_usage_and_cost_across_the_session` |
//! | fails fast after the $tokenKind limit when the session cannot request input | `adam-harness/src/tool_loop/tests/ported/audit.rs` `fails_fast_after_the_token_limit_when_the_session_cannot_request_input` (all three cases) |
//! | passes deferred input and history to turn resolvers while a session limit is open (memory: %s) | `adam-harness/src/tool_loop/tests/ported/audit.rs` `passes_deferred_input_and_history_to_turn_resolvers_while_a_session_limit_is_open` (memory: false). **memory: true not ported**: the recall runs in adam-runtime's memory lifecycle, which adam-harness cannot drive |
//! | parks on a deterministic continuation prompt when the session reaches its token limit | `adam-harness/src/tool_loop/tests/ported.rs` `parks_on_a_deterministic_continuation_prompt_when_the_session_reaches_its_token_limit` |
//! | parks and grants a fresh model token-cost budget | `adam-harness/src/tool_loop/tests/ported.rs` `parks_and_grants_a_fresh_model_token_cost_budget` |
//! | grants a fresh token budget when the user continues past the limit prompt | `adam-harness/src/tool_loop/tests/ported.rs` `grants_a_fresh_token_budget_when_the_user_continues_past_the_limit_prompt` |
//! | grants the budget when the user types the continue option as plain text | `adam-harness/src/tool_loop/tests/ported.rs` `grants_the_budget_when_the_user_types_the_continue_option_as_plain_text` |
//! | cancels the turn when the user declines the limit continuation prompt | `adam-harness/src/tool_loop/tests/ported.rs` `cancels_the_turn_when_the_user_declines_the_limit_continuation_prompt` |
//! | declines with the same cancellation when the prompt was proxied to a task session | `adam-harness/src/tool_loop/tests/ported.rs` `declines_with_the_same_cancellation_when_the_prompt_was_proxied_to_a_task_session` |
//! | fails a zero-budget session instead of raising a continuation that cannot grant tokens | `adam-harness/src/tool_loop/tests/ported.rs` `fails_a_zero_budget_session_instead_of_raising_a_continuation_that_cannot_grant_tokens` |
//! | keeps one limit prompt pending when the user replies without answering it | `adam-harness/src/tool_loop/tests/ported.rs` `keeps_one_limit_prompt_pending_when_the_user_replies_without_answering_it` |
//! | preserves approval gates on step-scoped dynamic tools | adapted: the durable dynamic-callback registry lives in adam-runtime; `adam-runtime/src/lifecycles/dynamic_tool_lifecycle_parity_tests.rs` `propagates_approval_from_a_step_scoped_entry_into_the_harness_tool`, with the harness side in `approval_resume.rs` `records_the_scoped_key_for_a_structured_approval_of_a_step_dynamic_tool` |
//! | preserves a user-authored web_search tool instead of replacing it with the provider tool | `adam-harness/src/tool_loop/tests/ported/audit.rs` `preserves_a_user_authored_web_search_tool_instead_of_replacing_it_with_the_provider_tool` |
//! | returns done when task mode finishes with stop | `adam-harness/src/tool_loop.rs` `returns_done_when_task_mode_finishes_with_stop` |
//! | returns an empty successful result when a task chooses not to deliver | `adam-harness/src/tool_loop/tests/ported.rs` `returns_an_empty_successful_result_when_a_task_chooses_not_to_deliver` |
//! | emits result.completed when a run output schema is requested | `adam-harness/src/tool_loop/tests/ported/model_call_options.rs` `emits_result_completed_when_a_run_output_schema_is_requested` |
//! | produces structured task output when a schema is in effect | `adam-harness/src/tool_loop.rs` `produces_structured_task_output_when_a_schema_is_in_effect` |
//! | parks a scheduled task turn while its launched background task is pending | `adam-harness/src/tool_loop/tests/ported/audit.rs` `parks_a_scheduled_task_turn_while_its_launched_background_task_is_pending` |
//! | fails a task turn as an error when structured output is not produced | `adam-harness/src/tool_loop/tests/ported.rs` `fails_a_task_turn_as_an_error_when_structured_output_is_not_produced` |
//! | does not offer final_output when no schema is in effect | `adam-harness/src/tool_loop.rs` `does_not_offer_final_output_when_no_schema_is_in_effect` |
//! | treats a final_output call as terminal even alongside an executing tool | `adam-harness/src/tool_loop/tests/ported.rs` `treats_a_final_output_call_as_terminal_even_alongside_an_executing_tool` |
//! | parks a conversation when requested structured output is not fulfilled | `adam-harness/src/tool_loop/tests/ported.rs` `parks_a_conversation_when_requested_structured_output_is_not_fulfilled` |
//! | returns only the final assistant reply when a completed task step includes tool work | `adam-harness/src/tool_loop/tests/ported/audit.rs` `returns_only_the_final_assistant_reply_when_a_completed_task_step_includes_tool_work` |
//! | returns next: runStep (continue) when model makes tool calls | `adam-harness/src/tool_loop/tests/ported.rs` `returns_next_run_step_continue_when_model_makes_tool_calls` |
//! | parks when a completed step also includes tool calls and tool results | `adam-harness/src/tool_loop/tests/ported/audit.rs` `parks_when_a_completed_step_also_includes_tool_calls_and_tool_results` |
//! | continues when a step ends on a tool result even if the SDK reports stop | `adam-harness/src/tool_loop/tests/ported/audit.rs` `continues_when_a_step_ends_on_a_tool_result_even_if_the_sdk_reports_stop` |
//! | normalizes persisted tool-call messages before storing them on the session | `adam-harness/src/tool_loop/tests/ported/audit.rs` `normalizes_persisted_tool_call_messages_before_storing_them_on_the_session` |
//! | parks without input (tool continuation) on stop | `adam-harness/src/tool_loop/tests/ported.rs` `parks_without_input_tool_continuation_on_stop` |
//! | returns park (next: null) when model finishes with non-stop reason | `adam-harness/src/tool_loop/tests/ported.rs` `returns_park_next_null_when_model_finishes_with_non_stop_reason` |
//! | emits session, turn, and step lifecycle events on first user message | `adam-harness/src/tool_loop.rs` `emits_session_turn_and_step_lifecycle_events_on_first_user_message` |
//! | does not emit turn preamble on tool continuation (no input) | `adam-harness/src/tool_loop.rs` `does_not_emit_turn_preamble_on_tool_continuation_no_input` |
//! | preserves turn ids across recreated harness instances during tool continuation | `adam-harness/src/tool_loop/tests/ported/model_call_options.rs` `preserves_turn_ids_across_recreated_harness_instances_during_tool_continuation` |
//! | reports content-filter without retrying (text: %j) | `adam-harness/src/tool_loop/tests/ported/audit.rs` `reports_content_filter_without_retrying_in_each_mode`, which also covers `RunMode::Task` (current eve dropped the `%s mode` parametrization the title once carried; `each_mode` is a superset) |
//! | throws a distinct content-filter error on the non-streaming path without reissue | `adam-harness/src/tool_loop/tests/ported.rs` `throws_a_distinct_content_filter_error_on_the_non_streaming_path_without_reissue` |
//! | emits session.completed instead of session.waiting in task mode | `adam-harness/src/tool_loop/tests/ported.rs` `emits_session_completed_instead_of_session_waiting_in_task_mode` |
//! | emits actions.requested and action.result on tool call step | `adam-harness/src/tool_loop.rs` `emits_actions_requested_and_action_result_on_tool_call_step` |
//! | skips AI-SDK-marked invalid tool calls so a malformed JSON payload does not crash the harness | `adam-harness/src/tool_loop/tests/ported.rs` `skips_ai_sdk_marked_invalid_tool_calls_so_a_malformed_json_payload_does_not_crash_the_harness` |
//! | feeds non-object tool call input back to the model as a failed tool result | `adam-harness/src/tool_loop/tests/ported.rs` `feeds_non_object_tool_call_input_back_to_the_model_as_a_failed_tool_result` |
//! | only emits valid tool calls when a step mixes valid and invalid tool calls | `adam-harness/src/tool_loop/tests/ported/audit.rs` `only_emits_valid_tool_calls_when_a_step_mixes_valid_and_invalid_tool_calls` |
//! | skips invalid runtime-action tool calls instead of parking them in the pending batch | `adam-harness/src/tool_loop/tests/ported/audit.rs` `skips_invalid_runtime_action_tool_calls_instead_of_parking_them_in_the_pending_batch` |
//! | stamps live emission state onto a parked coordination batch so resume is a continuation | `adam-harness/src/tool_loop/tests/ported/audit.rs` `stamps_live_emission_state_onto_a_parked_coordination_batch_so_resume_is_a_continuation` |
//! | emits failed action.result from tool response messages when the stream and toolResults omit it | `adam-harness/src/tool_loop/tests/ported/audit.rs` `emits_failed_action_result_from_tool_response_messages_when_the_stream_and_tool_results_omit_it` |
//! | continues the tool loop when load_skill fails during local tool execution | `adam-harness/src/tool_loop/tests/ported/audit.rs` `continues_the_tool_loop_when_load_skill_fails_during_local_tool_execution` |
//! | prefers toolResults over response messages when the stream omits the result | adapted, no port: eve picks between three AI SDK result sources (stream, `toolResults`, response messages); adam's only source is the execution itself, whose `action.result` shape is `tool_loop.rs` `emits_actions_requested_and_action_result_on_tool_call_step` |
//! | propagates streamed cancellation without waiting for onStepEnd or emitting failures | `adam-harness/src/tool_loop/tests/ported/audit.rs` `propagates_streamed_cancellation_without_waiting_for_on_step_end_or_emitting_failures` |
//! | does not retry or recover a model call once the turn signal has aborted | `adam-harness/src/tool_loop/tests/ported.rs` `does_not_retry_or_recover_a_model_call_once_the_turn_signal_has_aborted` |
//! | retries a model call after an undici body timeout | `adam-harness/src/tool_loop/tests/ported/audit.rs` `retries_a_model_call_after_an_undici_body_timeout` |
//! | feeds malformed provider web search input back to the model | `adam-harness/src/tool_loop/tests/ported/provider_search.rs` `feeds_malformed_provider_web_search_input_back_to_the_model` |
//! | does not start a model call when the turn signal is already aborted | `adam-harness/src/tool_loop/tests/ported.rs` `does_not_start_a_model_call_when_the_turn_signal_is_already_aborted` |
//! | emits a recoverable failure cascade and parks the session on a non-terminal model-call error | `adam-harness/src/tool_loop/tests/ported.rs` `emits_a_recoverable_failure_cascade_and_parks_the_session_on_a_non_terminal_model_call_error` |
//! | parks the session for the recoverable AI Gateway error: $message | `adam-harness/src/tool_loop/tests/ported/audit.rs` `parks_the_session_for_the_recoverable_ai_gateway_error` |
//! | rethrows a recoverable task-mode model error for durable step retry | `adam-harness/src/tool_loop/tests/ported.rs` `rethrows_a_recoverable_task_mode_model_error_for_durable_step_retry` |
//! | parks the session on an ambiguous GatewayInternalServerError 400 model-call error | `adam-harness/src/tool_loop/tests/ported/audit.rs` `parks_the_session_on_an_ambiguous_gateway_internal_server_error_400_model_call_error` |
//! | emits the full terminal failure cascade on a structural 4xx model-call error | `adam-harness/src/tool_loop/tests/ported.rs` `emits_the_full_terminal_failure_cascade_on_a_structural_4xx_model_call_error` |
//! | surfaces a terminal model-call error to the parent as a failed task result | `adam-harness/src/tool_loop/tests/ported.rs` `surfaces_a_terminal_model_call_error_to_the_parent_as_a_failed_task_result` |
//! | surfaces a terminal model-call error to a delegated conversation caller | `adam-harness/src/tool_loop/tests/ported.rs` `surfaces_a_terminal_model_call_error_to_a_delegated_conversation_caller` |
//! | emits the full terminal failure cascade on an explicit Gateway invalid-request error | `adam-harness/src/tool_loop/tests/ported/audit.rs` `emits_the_full_terminal_failure_cascade_on_an_explicit_gateway_invalid_request_error` |
//! | keeps the degraded toolset when the dropped-tool retry comes back empty | `adam-harness/src/tool_loop/tests/ported/recovery.rs` `keeps_the_degraded_toolset_when_the_dropped_tool_retry_comes_back_empty` |
//! | parks recoverably when the dropped-tool retry and its reissue both come back empty | `adam-harness/src/tool_loop/tests/ported/recovery.rs` `parks_recoverably_when_the_dropped_tool_retry_and_its_reissue_both_come_back_empty` |
//! | bails terminally when the empty-response reissue hits a tool rejection | `adam-harness/src/tool_loop/tests/ported/recovery.rs` `bails_terminally_when_the_empty_response_reissue_hits_a_tool_rejection` |
//! | retries with the offending tool dropped and a one-shot system note | `adam-harness/src/tool_loop/tests/ported/recovery.rs` `retries_with_the_offending_tool_dropped_and_a_one_shot_system_note` |
//! | falls through to terminal cascade when recovery retry also fails | `adam-harness/src/tool_loop/tests/ported/recovery.rs` `falls_through_to_terminal_cascade_when_recovery_retry_also_fails` |
//! | does not retry when the error is unrelated to unsupported provider tools | `adam-harness/src/tool_loop/tests/ported/recovery.rs` `does_not_retry_when_the_error_is_unrelated_to_unsupported_provider_tools` |
//! | reissues an empty 'other' response once within the same step and recovers | `adam-harness/src/tool_loop/tests/ported.rs` `reissues_an_empty_other_response_once_within_the_same_step_and_recovers` |
//! | permits fresh reads in the empty-response retry instruction | `adam-harness/src/tool_loop/tests/ported/recovery.rs` `permits_fresh_reads_in_the_empty_response_retry_instruction`. New in the current eve checkout; found a parity bug while porting: `EMPTY_RESPONSE_NUDGE` still had adam's older wording, an outright "do not re-run tools" ban that contradicts eve's current instruction, which explicitly permits fresh reads (fixed in `tool_loop.rs` to match eve's exact string) |
//! | warns the model not to repeat a completed write | `adam-harness/src/tool_loop/tests/ported/recovery.rs` `warns_the_model_not_to_repeat_a_completed_write`. New in the current eve checkout; same `EMPTY_RESPONSE_NUDGE` fix as the case above |
//! | offers conditional delivery on an empty-response retry for a scheduled turn | `adam-harness/src/tool_loop/tests/ported/recovery.rs` `offers_conditional_delivery_on_an_empty_response_retry_for_a_scheduled_turn` |
//! | does not offer silent delivery on an initiating-task retry | `adam-harness/src/tool_loop/tests/ported/recovery.rs` `does_not_offer_silent_delivery_on_an_initiating_task_retry` |
//! | offers silent delivery on a user-auth scheduled initiating retry | `adam-harness/src/tool_loop/tests/ported/recovery.rs` `offers_silent_delivery_on_a_user_auth_scheduled_initiating_retry` |
//! | does not offer conditional delivery on a scheduled retry with an output schema | `adam-harness/src/tool_loop/tests/ported/recovery.rs` `does_not_offer_conditional_delivery_on_a_scheduled_retry_with_an_output_schema` |
//! | reissues a blank 'stop' response instead of treating it as intentional silence | `adam-harness/src/tool_loop/tests/ported.rs` `reissues_a_blank_stop_response_instead_of_treating_it_as_intentional_silence` |
//! | reissues once and recovers when the stream rejects with NoOutputGeneratedError | `adam-harness/src/tool_loop/tests/ported/recovery.rs` `reissues_once_and_recovers_when_the_stream_rejects_with_no_output_generated_error` |
//! | surfaces the empty-response failure when the rejecting stream's reissue also rejects | `adam-harness/src/tool_loop/tests/ported/recovery.rs` `surfaces_the_empty_response_failure_when_the_rejecting_stream_s_reissue_also_rejects` |
//! | surfaces a recoverable failure when the reissue also comes back empty | `adam-harness/src/tool_loop/tests/ported.rs` `surfaces_a_recoverable_failure_when_the_reissue_also_comes_back_empty` |
//! | fails a task run terminally when the reissue also comes back empty | `adam-harness/src/tool_loop/tests/ported.rs` `fails_a_task_run_terminally_when_the_reissue_also_comes_back_empty` |
//! | does not pin gateway routing when web_search is enabled | `adam-harness/src/tool_loop/tests/ported/audit.rs` `does_not_pin_gateway_routing_when_web_search_is_enabled` |
//! | emits assistant/tool events in response order when a step completes after tool work | `adam-harness/src/tool_loop/tests/ported.rs` `emits_assistant_tool_events_in_response_order_when_a_step_completes_after_tool_work` |
//! | emits each streamed tool call before its later result | `adam-harness/src/tool_loop/tests/ported/stream_ordering.rs` `emits_each_streamed_tool_call_before_its_later_result` |
//! | emits stream content before step actions | adapted, no port: eve's mocked provider search exists only in the response messages, never on the stream; its real-stream sibling is `adam-harness/src/tool_loop/tests/ported.rs` `emits_assistant_tool_events_in_response_order_when_a_step_completes_after_tool_work` |
//! | emits action.result before message events when a resumed tool-result lands ahead of the LLM call in the same step | `adam-harness/src/tool_loop/tests/ported/approval_resume.rs` `emits_action_result_before_message_events_when_a_resumed_tool_result_lands_ahead_of_the_llm_call_in_the_same_step` |
//! | emits authorization.required and parks when an approved tool returns an auth signal on the inline resume path | `adam-harness/src/tool_loop/tests/ported/approval_resume.rs` `emits_authorization_required_and_parks_when_an_approved_tool_returns_an_auth_signal_on_the_inline_resume_path` |
//! | persists the SDK's accumulated approval-resume messages into session history | `adam-harness/src/tool_loop/tests/ported/approval_resume.rs` `persists_the_sdks_accumulated_approval_resume_messages_into_session_history` |
//! | persists approved tool results when event handling is disabled | `adam-harness/src/tool_loop/tests/ported/approval_resume.rs` `persists_approved_tool_results_when_event_handling_is_disabled` |
//! | defers an agents announcement until an approved sibling tool has produced its result | `adam-harness/src/tool_loop/tests/ported/approval_resume.rs` `defers_an_agents_announcement_until_an_approved_sibling_tool_has_produced_its_result` |
//! | does not persist provider-executed deferred tool-results as generic tool messages | `adam-harness/src/tool_loop/tests/ported/provider_search.rs` `does_not_persist_provider_executed_deferred_tool_results_as_generic_tool_messages` |
//! | does not re-emit a provider web_search when its stream call lacks the provider marker | `adam-harness/src/tool_loop/tests/ported/provider_search.rs` `does_not_re_emit_a_provider_web_search_when_its_stream_call_lacks_the_provider_marker` |
//! | continues after provider-executed web_search follows assistant narration | `adam-harness/src/provider_tool_history.rs` `continues_after_provider_executed_web_search_follows_assistant_narration` |
//! | normalizes provider history before parking on an input request | `adam-harness/src/tool_loop/tests/ported/provider_search.rs` `normalizes_provider_history_before_parking_on_an_input_request` |
//! | continues after a provider-executed web_search returns without assistant text | `adam-harness/src/tool_loop/tests/ported/provider_search.rs` `continues_after_a_provider_executed_web_search_returns_without_assistant_text` |
//! | normalizes an unmarked provider call without assistant text | `adam-harness/src/provider_tool_history.rs` `normalizes_an_unmarked_provider_call_without_assistant_text` |
//! | emits provider-executed web_search errors through normal failed action results | `adam-harness/src/tool_loop/tests/ported/provider_search.rs` `emits_provider_executed_web_search_errors_through_normal_failed_action_results` |
//! | preserves AI-SDK StepResult getter properties when storing accumulated messages | adapted, no port: guards against object spread dropping JavaScript prototype getters; Rust step results are plain structs |
//! | emits parallel tool calls incrementally and preserves stream result order | `adam-harness/src/tool_loop/tests/ported/stream_ordering.rs` `emits_parallel_tool_calls_incrementally_and_preserves_stream_result_order` |
//! | emits each tool call as it streams across multiple assistant groups | `adam-harness/src/tool_loop/tests/ported/stream_ordering.rs` `emits_each_tool_call_as_it_streams_across_multiple_assistant_groups` |
//! | parks tool approval with one durable model-visible projection | `adam-harness/src/tool_loop.rs` `parks_tool_approval_with_one_durable_model_visible_projection` |
//! | does not park on automatic $label records | `adam-harness/src/tool_loop/tests/ported/audit.rs` `does_not_park_on_automatic_approval_records` (approval and denial) |
//! | keeps one pending approval across many follow-up questions | explicit `Join` policy: `adam-harness/src/tool_loop/tests/ported.rs` `explicit_join_keeps_one_pending_approval_across_many_follow_up_questions`; default withdrawal: `crates/adam-harness/tests/steering_approvals.rs` |
//! | executes an unrelated tool while an earlier approval stays open | `adam-harness/src/tool_loop/tests/ported.rs` `executes_an_unrelated_tool_after_withdrawing_an_earlier_approval` (default withdrawal) |
//! | releases a message wedged behind an approval by an earlier version | `adam-harness/src/tool_loop/tests/ported.rs` `releases_a_message_wedged_behind_an_approval_by_an_earlier_version` |
//! | consumes text approval shortcuts without appending them as user messages | `adam-harness/src/tool_loop/tests/ported.rs` `consumes_text_approval_shortcuts_without_appending_them_as_user_messages` |
//! | defers durable and ephemeral context past the approval-response model call | `adam-harness/src/tool_loop/tests/ported/approval_resume.rs` `defers_durable_and_ephemeral_context_past_the_approval_response_model_call` |
//! | follow-up message precedes a late approval denial in committed history | `adam-harness/src/tool_loop/tests/ported.rs` `follow_up_message_precedes_a_late_approval_denial_in_committed_history` |
//! | defers an unrelated message behind an open approval in $label mode | `adam-harness/src/tool_loop/tests/ported.rs` `defers_an_unrelated_message_behind_an_open_approval_in_task_mode`, `defers_an_unrelated_message_behind_an_open_approval_in_delegated_task_mode` |
//! | resolves text $reply before replaying a deferred task message | `adam-harness/src/tool_loop/tests/ported.rs` `resolves_text_reply_before_replaying_a_deferred_task_message`, `resolves_text_approve_before_replaying_a_deferred_task_message`, `resolves_text_cancel_before_replaying_a_deferred_task_message` |
//! | emits compaction.requested and compaction.completed when compaction triggers | `adam-harness/src/tool_loop/tests/ported.rs` `emits_compaction_requested_and_compaction_completed_when_compaction_triggers` |
//! | resolves model and step capabilities before compacting the final request | `adam-harness/src/tool_loop/tests/ported/manual_compaction.rs` `resolves_model_and_step_capabilities_before_compacting_the_final_request` |
//! | clears static and dynamic user instructions without rerunning lifecycle events | `adam-harness/src/tool_loop/tests/ported/manual_compaction.rs` `clears_static_and_dynamic_user_instructions_without_rerunning_lifecycle_events` |
//! | compacts user instructions as ordinary history without starting a model turn | `adam-harness/src/tool_loop/tests/ported/manual_compaction.rs` `compacts_user_instructions_as_ordinary_history_without_starting_a_model_turn` |
//! | returns an empty session to its waiting boundary after manual compaction | `adam-harness/src/tool_loop/tests/ported/manual_compaction.rs` `returns_an_empty_session_to_its_waiting_boundary_after_manual_compaction` |
//! | returns a failed manual compaction to its waiting boundary | `adam-harness/src/tool_loop/tests/ported/manual_compaction.rs` `returns_a_failed_manual_compaction_to_its_waiting_boundary` |
//! | returns a failed manual model resolution to its waiting boundary | `adam-harness/src/tool_loop/tests/ported/manual_compaction.rs` `returns_a_failed_manual_model_resolution_to_its_waiting_boundary` |
//! | uses the authored compaction model when one is configured | `adam-harness/src/tool_loop/tests/ported/manual_compaction.rs` `uses_the_authored_compaction_model_when_one_is_configured` |
//! | emits reasoning.completed when reasoning text is available | `adam-harness/src/tool_loop/tests/ported.rs` `emits_reasoning_completed_when_reasoning_text_is_available` |
//! | emits message.appended deltas while preserving message.completed for completed-only consumers | `adam-harness/src/tool_loop/tests/ported.rs` `emits_message_appended_deltas_while_preserving_message_completed_for_completed_only_consumers` |
//! | stores the exact input token count from the completed model step | `adam-harness/src/tool_loop/tests/ported.rs` `stores_the_exact_input_token_count_from_the_completed_model_step` |
//! | compaction appends a framework continuation when recent window trails with assistant | `adam-harness/src/tool_loop/tests/ported/audit.rs` `compaction_appends_a_framework_continuation_when_recent_window_trails_with_assistant` |
//! | preserves the gateway-cached prompt prefix across tool steps and user turns | `adam-harness/src/tool_loop/tests/ported/audit.rs` `preserves_the_gateway_cached_prompt_prefix_across_tool_steps_and_user_turns` |
//! | threads the active caller into OpenAI provider options across turns | `adam-harness/src/tool_loop/tests/ported.rs` `threads_the_active_caller_into_openai_provider_options_across_turns` |
//! | gateway-auto path: merges gateway.caching='auto' into providerOptions for string model ids | `adam-harness/src/tool_loop/tests/ported.rs` `gateway_auto_path_merges_gateway_caching_auto_into_provideroptions_for_string_model_ids` |
//! | gateway-auto path: preserves author-provided gateway.order | `adam-harness/src/tool_loop/tests/ported.rs` `gateway_auto_path_preserves_author_provided_gateway_order` |
//! | gateway-auto path: respects author override of gateway.caching | `adam-harness/src/tool_loop/tests/ported.rs` `gateway_auto_path_respects_author_override_of_gateway_caching` |
//! | anthropic-direct path: marks the last tool without dropping approval | `adam-harness/src/tool_loop/tests/ported.rs` `anthropic_direct_path_marks_the_last_tool_without_dropping_approval` |
//! | anthropic-direct path: prepareStep marks last user and last assistant messages | `adam-harness/src/tool_loop/tests/ported.rs` `anthropic_direct_path_preparestep_marks_last_user_and_last_assistant_messages` |
//! | none path: direct OpenAI instance gets no caching changes | `adam-harness/src/tool_loop/tests/ported.rs` `none_path_direct_openai_instance_gets_no_caching_changes` |
//! | step.completed event includes usage and cache stats | `adam-harness/src/tool_loop/tests/ported.rs` `step_completed_event_includes_usage_and_cache_stats` |
//! | step.completed event omits usage when the model reports none | `adam-harness/src/tool_loop/tests/ported.rs` `step_completed_event_omits_usage_when_the_model_reports_none` |
//! | step.completed event includes gateway cost when tokens are absent | `adam-harness/src/tool_loop/tests/ported.rs` `step_completed_event_includes_gateway_cost_when_tokens_are_absent` |
//! | sets x-title and http-referer headers for gateway-routed string models | `adam-harness/src/tool_loop/tests/ported.rs` `sets_x_title_and_http_referer_headers_for_gateway_routed_string_models` |
//! | falls back to agentId when agentName is not set | `adam-harness/src/tool_loop/tests/ported.rs` `falls_back_to_agentid_when_agentname_is_not_set` |
//! | uses VERCEL_URL when VERCEL_PROJECT_PRODUCTION_URL is not set | `adam-harness/src/tool_loop/tests/ported.rs` `uses_vercel_url_when_vercel_project_production_url_is_not_set` |
//! | does not set attribution headers for non-gateway model objects | `adam-harness/src/tool_loop/tests/ported.rs` `does_not_set_attribution_headers_for_non_gateway_model_objects` |
//! | sets the eve user-agent for explicit Gateway model objects | `adam-harness/src/tool_loop/tests/ported.rs` `sets_the_eve_user_agent_for_explicit_gateway_model_objects` |
//! | sets the eve user-agent when no app attribution is available | `adam-harness/src/tool_loop/tests/ported.rs` `sets_the_eve_user_agent_when_no_app_attribution_is_available` |
//! | derives compaction attribution from the compaction model | `adam-harness/src/tool_loop/tests/ported.rs` `derives_compaction_attribution_from_the_compaction_model` |
//! | stores turn trace state on session when telemetry is enabled | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `stores_turn_trace_state_on_session_when_telemetry_is_enabled` |
//! | does not store turn trace state when telemetry is disabled | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `does_not_store_turn_trace_state_when_telemetry_is_disabled` |
//! | continuation step restores the persisted parent as a remote trace context | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `continuation_step_restores_the_persisted_parent_as_a_remote_trace_context` |
//! | keeps integrations metadata-only on a rejected trace | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `keeps_integrations_metadata_only_on_a_rejected_trace` |
//! | keeps compaction telemetry metadata-only on a rejected trace | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `keeps_compaction_telemetry_metadata_only_on_a_rejected_trace` |
//! | keeps the content-capable lifecycle bridge active on a rejected trace | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `keeps_the_content_capable_lifecycle_bridge_active_on_a_rejected_trace` |
//! | keeps provider content independent from emitted OTel content policy | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `keeps_provider_content_independent_from_emitted_otel_content_policy` |
//! | applies the explicit %s/%s capture decision | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `applies_the_explicit_true_true_capture_decision`, `applies_the_explicit_true_false_capture_decision`, `applies_the_explicit_false_true_capture_decision`, `applies_the_explicit_false_false_capture_decision` |
//! | lets destination capture settings narrow an explicit content decision | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `lets_destination_capture_settings_narrow_an_explicit_content_decision` |
//! | uses the injected decision instead of reinterpreting the trace seed | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `uses_the_injected_decision_instead_of_reinterpreting_the_trace_seed` |
//! | emits the authored turn trace with the session and turn preamble | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `emits_the_authored_turn_trace_with_the_session_and_turn_preamble` |
//! | injects eve.version alongside session context when runtimeContext is configured | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `injects_eve_version_alongside_session_context_when_runtime_context_is_configured` |
//! | injects one provider-neutral bridge when lifecycle hooks opt in | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `injects_one_provider_neutral_bridge_when_lifecycle_hooks_opt_in` |
//! | publishes a delegation action when the AI SDK skips execution callbacks | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `publishes_a_delegation_action_when_the_ai_sdk_skips_execution_callbacks` |
//! | composes the bridge with every registered integration | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `composes_the_bridge_with_every_registered_integration` |
//! | emits hosted unknown model telemetry without content | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `emits_hosted_unknown_model_telemetry_without_content` |
//! | keeps unknown model telemetry content in development | `adam-instrumentation-runtime/tests/tool_loop_telemetry_eve_ports.rs` `keeps_unknown_model_telemetry_content_in_development` |
//! | merges runtime context before emitting step.started | `adam-harness/src/tool_loop/tests/ported/runtime_context.rs` `merges_runtime_context_before_emitting_step_started` |
//! | continues the normal turn flow when runtime context throws | `adam-harness/src/tool_loop/tests/ported/runtime_context.rs` `continues_the_normal_turn_flow_when_runtime_context_throws` |
//! | resolves runtime context for each step and turn coordinate | `adam-harness/src/tool_loop/tests/ported/runtime_context.rs` `resolves_runtime_context_for_each_step_and_turn_coordinate` |
//! | stages inlinable FilePart bytes into the sandbox, hydrates them as bytes for the model call, and persists refs (not bytes) to session.history | `adam-harness/src/tool_loop/tests/ported.rs` `stages_inlinable_filepart_bytes_into_the_sandbox_hydrates_them_as_bytes_for_the_model_call_and_persists_refs_not_bytes_to_session_history` |
//! | stages non-inlinable FilePart bytes into the sandbox and hands the model a text reference instead of bytes | `adam-harness/src/tool_loop/tests/ported.rs` `stages_non_inlinable_filepart_bytes_into_the_sandbox_and_hands_the_model_a_text_reference_instead_of_bytes` |
//! | appends durable channel context as user messages | `adam-harness/src/tool_loop/tests/ported.rs` `appends_durable_channel_context_as_user_messages` |
//! | routes role:system durable history into instructions, not messages | `adam-harness/src/tool_loop/tests/ported.rs` `routes_role_system_durable_history_into_instructions_not_messages` |
//! | persists context strings in session history as user messages | `adam-harness/src/tool_loop/tests/ported.rs` `persists_context_strings_in_session_history_as_user_messages` |
//! | does not replay ephemeral client context on later turns | `adam-harness/src/tool_loop/tests/ported.rs` `does_not_replay_ephemeral_client_context_on_later_turns` |
//! | keeps client context at a stable prompt position through every step of its turn | `adam-harness/src/tool_loop/tests/ported.rs` `keeps_client_context_at_a_stable_prompt_position_through_every_step_of_its_turn` |
//! | persists framework context across durable steps ($scenario, changed: $changed) | `adam-harness/src/tool_loop/tests/ported/audit.rs` `persists_framework_context_across_durable_steps` (all eight cases) |
//! | does not advance history state when the model call fails | `adam-harness/src/tool_loop/tests/ported.rs` `does_not_advance_history_state_when_the_model_call_fails` |
//! | does not advance history state when recording the step result fails | `adam-harness/src/tool_loop/tests/ported.rs` `does_not_advance_history_state_when_recording_the_step_result_fails` |
//! | retains completed compaction when the next model call fails | `adam-harness/src/tool_loop/tests/ported/compaction_context.rs` `retains_completed_compaction_when_the_next_model_call_fails` |
//! | reannounces unchanged context after %s replaces history | `adam-harness/src/tool_loop/tests/ported/compaction_context.rs` `reannounces_unchanged_context_after_automatic_compaction_replaces_history`, `reannounces_unchanged_context_after_clear_replaces_history`, `reannounces_unchanged_context_after_manual_compaction_replaces_history` |
//! | skips empty skill announcements without rewriting earlier history | `adam-harness/src/tool_loop/tests/ported.rs` `skips_empty_skill_announcements_without_rewriting_earlier_history` |
//! | keeps ephemeral client context out of compaction and its token baseline | `adam-harness/src/tool_loop/tests/ported/compaction_context.rs` `keeps_ephemeral_client_context_out_of_compaction_and_its_token_baseline` |
//! | leaves instructions unchanged when no context is provided | `adam-harness/src/tool_loop/tests/ported.rs` `leaves_instructions_unchanged_when_no_context_is_provided` |
//! | adds conditional-delivery guidance to a top-level scheduled turn | `adam-harness/src/tool_loop/tests/ported.rs` `adds_conditional_delivery_guidance_to_a_top_level_scheduled_conversation_turn`, `adds_conditional_delivery_guidance_to_a_top_level_scheduled_task_turn` (current eve dropped the `%s` conversation/task parametrization the title once carried and tests only the conversation path; adam keeps both, a superset) |
//! | does not add conditional-delivery guidance when a scheduled turn has an output schema | `adam-harness/src/tool_loop/tests/ported.rs` `does_not_add_conditional_delivery_guidance_when_a_scheduled_conversation_turn_has_an_output_schema`, `does_not_add_conditional_delivery_guidance_when_a_scheduled_task_turn_has_an_output_schema` (same drop of the `%s` parametrization; adam keeps both) |
//! | does not add conditional-delivery guidance to an ordinary task run | `adam-harness/src/tool_loop/tests/ported.rs` `does_not_add_conditional_delivery_guidance_to_an_ordinary_task_run` |
//! | adds initiating task-reporting guidance without enabling silent delivery | `adam-harness/src/tool_loop/tests/ported.rs` `adds_initiating_task_reporting_guidance_without_enabling_silent_delivery` |
//! | routes later-turn initiating task context through user messages | `adam-harness/src/tool_loop/tests/ported.rs` `routes_later_turn_initiating_task_context_through_user_messages` |
//! | does not inject initiating task state during the %s phase | `adam-harness/src/tool_loop/tests/ported.rs` `does_not_inject_initiating_task_state_during_the_none_phase`, `does_not_inject_initiating_task_state_during_the_pending_phase`, `does_not_inject_initiating_task_state_during_the_settled_phase` |
//! | keeps a scheduled initiating task turn conditionally deliverable | `adam-harness/src/tool_loop/tests/ported.rs` `keeps_a_scheduled_initiating_task_turn_conditionally_deliverable` |
//! | does not apply session schedule provenance to a later human turn | `adam-harness/src/tool_loop/tests/ported.rs` `does_not_apply_session_schedule_provenance_to_a_later_human_turn` |
//! | does not inject or retain silence guidance after a pending task wake | `adam-harness/src/tool_loop/tests/ported.rs` `does_not_inject_or_retain_silence_guidance_after_a_pending_task_wake` |
//! | auto permits a silent %s result turn | `adam-harness/src/tool_loop/tests/ported/task_delivery_policy.rs` `auto_permits_a_silent_pending_or_settled_result_turn` |
//! | adds settled task-delivery guidance to a top-level framework wake | `adam-harness/src/tool_loop/tests/ported.rs` `adds_settled_task_delivery_guidance_to_a_top_level_framework_wake` |
//! | does not add conditional-delivery guidance to a task-owned conversation child | `adam-harness/src/tool_loop/tests/ported.rs` `does_not_add_conditional_delivery_guidance_to_a_task_owned_conversation_child` |
//! | routes dynamic instruction messages from durable keys into instructions | `adam-harness/src/tool_loop/tests/ported.rs` `routes_dynamic_instruction_messages_from_durable_keys_into_instructions` |
//! | commits dynamic user instructions before the current delivery in model history | `adam-harness/src/tool_loop/tests/ported/audit.rs` `commits_dynamic_user_instructions_before_the_current_delivery_in_model_history` |
//! | preserves the Anthropic system cache breakpoint when merging instructions | `adam-harness/src/tool_loop/tests/ported.rs` `preserves_the_anthropic_system_cache_breakpoint_when_merging_instructions` |
//! | does not persist dynamic instruction messages to session history | `adam-harness/src/tool_loop/tests/ported.rs` `does_not_persist_dynamic_instruction_messages_to_session_history` |
//! | logs the full Error (stack/cause) when a tool execution fails | `adam-harness/src/tool_loop/tests/ported/logging.rs` `logs_the_full_error_stack_cause_when_a_tool_execution_fails` |
//! | does not log on a successful tool output | `adam-harness/src/tool_loop/tests/ported/logging.rs` `does_not_log_on_a_successful_tool_output` |
//! | logs stream/tool-loop errors via onError | `adam-harness/src/tool_loop/tests/ported/logging.rs` `logs_stream_tool_loop_errors_via_on_error` |
//! | skips the raw dump for recognized configuration failures | `adam-harness/src/tool_loop/tests/ported/logging.rs` `skips_the_raw_dump_for_recognized_configuration_failures` |
//! | skips synthesized results for provider-executed calls already answered inline | `adam-harness/src/tool_loop/tests/ported.rs` `skips_synthesized_results_for_provider_executed_calls_already_answered_inline` |
//! | still backfills calls with no result anywhere | `adam-harness/src/tool_loop/tests/ported.rs` `still_backfills_calls_with_no_result_anywhere` |
//! | dedupes against results already in tool messages | `adam-harness/src/tool_loop/tests/ported.rs` `dedupes_against_results_already_in_tool_messages` |
//! | parks a failed %s and accepts the next turn | `adam-harness/src/tool_loop/tests/ported.rs` `parks_a_failed_turn_started_and_accepts_the_next_turn`, `parks_a_failed_step_started_and_accepts_the_next_turn` |
//! | fails the current later step without invoking another model | `adam-harness/src/tool_loop/tests/ported.rs` `fails_the_current_later_step_without_invoking_another_model` |
//! | lets a failed failure handler escalate | `adam-harness/src/tool_loop/tests/ported.rs` `lets_a_failed_failure_handler_escalate` |
//! | keeps task failures terminal | `adam-harness/src/tool_loop/tests/ported.rs` `keeps_task_failures_terminal` |
//! | keeps runtime preamble failures terminal | `adam-harness/src/tool_loop/tests/ported.rs` `keeps_runtime_preamble_failures_terminal` |
//! | preserves explicit cancellation from a boundary handler | `adam-harness/src/tool_loop/tests/ported.rs` `preserves_explicit_cancellation_from_a_boundary_handler` |

use super::*;
use crate::handles::store::AGENT_HANDLES_STATE_KEY;
use adam_tasks::empty_delivery::EMPTY_DELIVERY_SENTINEL;
use std::sync::atomic::{AtomicUsize, Ordering};

fn state(value: JsonValue) -> Option<crate::types::SessionStateMap> {
    Some(serde_json::from_value(value).unwrap())
}

fn request_messages(model: &ScriptedModel, index: usize) -> Vec<JsonValue> {
    model.requests.lock()[index]
        .messages
        .iter()
        .map(|message| serde_json::to_value(message).unwrap())
        .collect()
}

fn request_tool_names(model: &ScriptedModel, index: usize) -> Vec<String> {
    model.requests.lock()[index]
        .tools
        .iter()
        .map(|tool| tool.name().to_string())
        .collect()
}

fn hello_reply() -> StdArc<ScriptedModel> {
    ScriptedModel::new(|_, _| Ok(reply("Hello!", FinishReason::Stop)))
}

fn hello_assistant() -> JsonValue {
    json!({ "content": [{ "type": "text", "text": "Hello!" }], "role": "assistant" })
}

// --- history projection -------------------------------------------------------------------

#[tokio::test]
async fn uses_one_projected_history_view_for_step_consumers_while_preserving_raw_history() {
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Hello!");
        parts.push(finish(FinishReason::Stop, usage(123, 0)));
        Ok(parts)
    });
    let hidden = ModelMessage::user_text("HIDE_FROM_CONSUMERS");
    let projections = StdArc::new(AtomicUsize::new(0));
    let step_messages: StdArc<PlMutex<Vec<JsonValue>>> = StdArc::default();
    let dynamic_messages: StdArc<PlMutex<Vec<JsonValue>>> = StdArc::default();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    );
    let step_log = StdArc::clone(&step_messages);
    config.handle_event = Some(Arc::new(move |event, messages| {
        if event.event_type() == "step.started" {
            step_log
                .lock()
                .push(serde_json::to_value(messages.unwrap_or_default()).unwrap());
        }
        Box::pin(async { Ok(()) })
    }));
    let dynamic_log = StdArc::clone(&dynamic_messages);
    config.dispatch_dynamic_model_event = Some(Arc::new(move |input| {
        dynamic_log
            .lock()
            .push(serde_json::to_value(&input.messages).unwrap());
        Box::pin(async { Ok(()) })
    }));
    let hidden_projection = hidden.clone();
    let counter = StdArc::clone(&projections);
    config.history_projector = Some(Arc::new(move |messages, _state| {
        counter.fetch_add(1, Ordering::SeqCst);
        messages
            .iter()
            .filter(|message| **message != hidden_projection)
            .cloned()
            .collect()
    }));
    let mut session = test_session();
    session.history = messages(json!([
        { "content": "first", "kind": "user", "role": "user" },
        { "content": "HIDE_FROM_CONSUMERS", "kind": "user", "role": "user" },
        { "content": "second", "role": "assistant" },
    ]))
    .into();

    let result = adam_context::scoped(
        context_with(|_| {}),
        ToolLoopHarness::new(config).run_step(session, Some(user_input("third"))),
    )
    .await
    .unwrap();

    let expected_view = json!([
        { "content": "first", "kind": "user", "role": "user" },
        { "content": "second", "role": "assistant" },
        { "content": "third", "kind": "user", "role": "user" },
    ]);
    assert_eq!(*dynamic_messages.lock(), vec![expected_view.clone()]);
    assert_eq!(*step_messages.lock(), vec![expected_view.clone()]);
    assert_eq!(json!(request_messages(&model, 0)), expected_view);
    assert_eq!(
        history_json(&result.session),
        json!([
            { "content": "first", "kind": "user", "role": "user" },
            { "content": "HIDE_FROM_CONSUMERS", "kind": "user", "role": "user" },
            { "content": "second", "role": "assistant" },
            { "content": "third", "kind": "user", "role": "user" },
            hello_assistant(),
        ])
    );
    assert_eq!(result.session.compaction.last_known_input_tokens, Some(123));
    assert_eq!(
        result.session.compaction.last_known_prompt_message_count,
        Some(3)
    );
    assert!(projections.load(Ordering::SeqCst) >= 2);
}

#[tokio::test]
async fn removes_blank_text_blocks_from_persisted_history_before_the_provider_call() {
    let model = hello_reply();
    let mut session = test_session();
    session.history = messages(json!([
        { "content": " ", "role": "assistant" },
        {
            "content": [
                { "text": "", "type": "text" },
                { "text": "Previous reply", "type": "text" },
            ],
            "role": "assistant",
        },
    ]))
    .into();

    ok_harness(RunMode::Conversation, &model)
        .run_step(session, Some(user_input("Continue")))
        .await
        .unwrap();

    assert_eq!(
        request_messages(&model, 0),
        vec![
            json!({ "content": [{ "text": "Previous reply", "type": "text" }], "role": "assistant" }),
            json!({ "content": "Continue", "kind": "user", "role": "user" }),
        ]
    );
}

// --- empty delivery sentinel --------------------------------------------------------------

async fn parks_without_delivery_on_a_sentinel_only_response(sentinel: &str) {
    let text = format!(" \n{sentinel}\t ");
    let collector = EventCollector::new();
    let model = ScriptedModel::new(move |_, _| Ok(reply(&text, FinishReason::Stop)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(
        history_json(&result.session),
        json!([{ "content": "Hi", "kind": "user", "role": "user" }])
    );
    assert_eq!(model.calls(), 1);
    assert_eq!(
        event_json(&collector, "message.completed")["data"]["message"],
        JsonValue::Null
    );
}

/// eve: "parks without delivery when a terminal response is only the %s sentinel" (literal).
#[tokio::test]
async fn parks_without_delivery_when_a_terminal_response_is_only_the_literal_sentinel() {
    parks_without_delivery_on_a_sentinel_only_response(EMPTY_DELIVERY_SENTINEL).await;
}

/// eve: "parks without delivery when a terminal response is only the %s sentinel"
/// (HTML-escaped).
#[tokio::test]
async fn parks_without_delivery_when_a_terminal_response_is_only_the_html_escaped_sentinel() {
    parks_without_delivery_on_a_sentinel_only_response("&lt;eve-empty-delivery/&gt;").await;
}

/// eve: "delivers and persists explanations that quote %s" (both sentinel spellings).
#[tokio::test]
async fn delivers_and_persists_explanations_that_quote_the_sentinel() {
    for sentinel in [EMPTY_DELIVERY_SENTINEL, "&lt;eve-empty-delivery/&gt;"] {
        let message =
            format!("The pending-task instruction requires `{sentinel}` and no other text.");
        let collector = EventCollector::new();
        let reply_text = message.clone();
        let model = ScriptedModel::new(move |_, _| Ok(reply(&reply_text, FinishReason::Stop)));
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        ));

        let result = harness
            .run_step(test_session(), Some(user_input("Hi")))
            .await
            .unwrap();

        assert!(result.next.is_park(), "{:?}", result.next);
        assert_eq!(
            history_json(&result.session),
            json!([
                { "content": "Hi", "kind": "user", "role": "user" },
                { "content": [{ "type": "text", "text": message }], "role": "assistant" },
            ])
        );
        assert_eq!(model.calls(), 1);
        let completed = events_of(&collector, "message.completed");
        assert!(
            completed
                .iter()
                .any(|event| event["data"]["message"] == json!(message)),
            "{completed:?}"
        );
        assert!(
            !completed
                .iter()
                .any(|event| event["data"]["message"].is_null()),
            "{completed:?}"
        );
    }
}

// --- advertised tools -----------------------------------------------------------------------

#[tokio::test]
async fn keeps_executable_tools_directly_available_to_the_model() {
    let model = hello_reply();
    ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42"))]),
        &model,
        &EventCollector::new(),
    ))
    .run_step(test_session(), Some(user_input("Hi")))
    .await
    .unwrap();

    let names = request_tool_names(&model, 0);
    assert!(names.contains(&"add".to_string()), "{names:?}");
    assert!(!names.contains(&"Workflow".to_string()), "{names:?}");
}

// --- agent handle announcements -------------------------------------------------------------

fn parked_handle(last_status: &str) -> JsonValue {
    json!({
        "address": {
            "continuationToken": "private-token",
            "kind": "agent/local",
            "sessionId": "child-session-123456789012",
        },
        "identity": {
            "id": "ag_research:123456789012",
            "name": "research",
            "nodeId": "subagents/research",
        },
        "lastStatus": last_status,
        "phase": "parked",
    })
}

fn handles_state(handles: Vec<JsonValue>) -> Option<crate::types::SessionStateMap> {
    state(json!({ AGENT_HANDLES_STATE_KEY: { "handles": handles } }))
}

fn content_of(message: &JsonValue) -> String {
    message["content"].as_str().unwrap_or_default().to_string()
}

#[tokio::test]
async fn announces_parked_agents_as_user_role_content_before_the_user_message_outside_the_system_prompt()
 {
    let model = hello_reply();
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    );
    config.history_projector = Some(Arc::new(|messages, _| messages.to_vec()));
    let mut session = test_session();
    session.agent.system = "You are a test assistant.".into();
    session.state = handles_state(vec![parked_handle("waiting")]);

    let result = ToolLoopHarness::new(config)
        .run_step(session, Some(user_input("Hi")))
        .await
        .unwrap();

    let system = system_contents(&model);
    assert_eq!(system, vec!["You are a test assistant.".to_string()]);
    let prompt = request_messages(&model, 0);
    assert!(
        prompt.iter().any(|message| message["role"] == json!("user")
            && message["kind"] == json!("context.state")
            && content_of(message).contains(
                "<agent id=\"ag_research:123456789012\" name=\"research\">waiting</agent>"
            )),
        "{prompt:?}"
    );
    assert_eq!(
        prompt.last().unwrap(),
        &json!({ "content": "Hi", "kind": "user", "role": "user" })
    );
    let announcement = &prompt[prompt.len() - 2];
    assert_eq!(announcement["kind"], json!("context.state"));
    assert_eq!(announcement["role"], json!("user"));
    assert!(content_of(announcement).contains("[Agents]"));
    assert!(
        !json!({ "system": system, "messages": prompt })
            .to_string()
            .contains("private-token")
    );
    let history = history_json(&result.session);
    assert!(
        history.as_array().unwrap().iter().any(|message| {
            message["kind"] == json!("context.state")
                && content_of(message).contains("<agent id=\"ag_research:123456789012\"")
        }),
        "{history}"
    );
}

#[tokio::test]
async fn skips_the_agents_snippet_when_no_handle_is_parked() {
    let model = hello_reply();
    let mut session = test_session();
    session.state = handles_state(vec![json!({
        "identity": {
            "id": "ag_research:123456789012",
            "name": "research",
            "nodeId": "subagents/research",
        },
        "operation": {
            "callId": "call-1",
            "id": "op-1",
            "kind": "start",
            "parentTurnId": "turn-1",
        },
        "phase": "starting",
        "target": { "continuationToken": "private-token", "kind": "agent/local" },
    })]);

    ok_harness(RunMode::Conversation, &model)
        .run_step(session, Some(user_input("Hi")))
        .await
        .unwrap();

    assert!(!system_contents(&model).join("\n").contains("<agents>"));
    assert!(
        !json!(request_messages(&model, 0))
            .to_string()
            .contains("<agents>")
    );
}

#[tokio::test]
async fn keeps_a_no_input_resume_provider_valid_when_a_parked_handle_is_announced() {
    let model = ScriptedModel::new(|_, _| Ok(reply("Done.", FinishReason::Stop)));
    let mut session = test_session();
    session.history = messages(json!([
        { "content": "Delegate this.", "kind": "user", "role": "user" },
        {
            "content": [{
                "input": { "message": "do it" },
                "toolCallId": "call-1",
                "toolName": "research",
                "type": "tool-call",
            }],
            "role": "assistant",
        },
        {
            "content": [{
                "output": { "type": "text", "value": "child answered" },
                "toolCallId": "call-1",
                "toolName": "research",
                "type": "tool-result",
            }],
            "role": "tool",
        },
    ]))
    .into();
    session.state = handles_state(vec![parked_handle("child answered")]);

    let result = ok_harness(RunMode::Conversation, &model)
        .run_step(session, None)
        .await
        .unwrap();

    let prompt = request_messages(&model, 0);
    let last = prompt.last().unwrap();
    assert_eq!(last["role"], json!("user"));
    assert_eq!(last["kind"], json!("context.state"));
    assert!(content_of(last).contains("<agent id=\"ag_research:123456789012\""));
    assert_eq!(
        prompt
            .iter()
            .filter(|message| message["role"] == json!("assistant"))
            .count(),
        1
    );
    assert!(!system_contents(&model).join("\n").contains("<agents>"));
    let history = history_json(&result.session);
    let history = history.as_array().unwrap();
    let persisted = &history[history.len() - 2];
    assert_eq!(persisted["kind"], json!("context.state"));
    assert_eq!(persisted["role"], json!("user"));
    assert!(content_of(persisted).contains("[Agents]"));
}

// --- session limits -------------------------------------------------------------------------

/// eve: "fails fast after the $tokenKind limit when the session cannot request input" (the
/// input, output and model token-cost cases).
#[tokio::test]
async fn fails_fast_after_the_usage_policy_when_the_session_cannot_request_input() {
    let totals = json!({ "cacheReadTokens": 2, "cacheWriteTokens": 1, "costUsd": 1.51, "inputTokens": 14, "outputTokens": 3, "sawCost": true });
    let predicates: [fn(
        adam_definitions::agent::SessionUsage,
    ) -> Result<bool, adam_definitions::BoxError>; 3] = [
        |usage| {
            Ok(usage
                .window
                .input_tokens
                .saturating_sub(usage.window.cache_read_tokens)
                >= 12)
        },
        |usage| Ok(usage.window.output_tokens >= 3),
        |usage| Ok(usage.window.cost_usd.unwrap_or(0.0) >= 1.5),
    ];
    for predicate in predicates {
        let collector = EventCollector::new();
        let model = hello_model();
        let mut config = scripted_config(RunMode::Task, HarnessToolMap::new(), &model, &collector);
        config.session_usage_limit =
            Some(adam_definitions::agent::SessionUsageLimit::new(predicate));
        let result = ToolLoopHarness::new(config)
            .run_step(
                reached_session(totals.clone()),
                Some(user_input("Hi again")),
            )
            .await
            .unwrap();
        assert_eq!(model.calls(), 0);
        let StepNext::Done(done) = &result.next else {
            panic!("expected done, got {:?}", result.next);
        };
        assert_eq!(
            done.output,
            json!("The session reached its configured usage limit.")
        );
        assert_eq!(done.is_error, Some(true));
        let failed = event_json(&collector, "step.failed");
        assert_eq!(failed["data"]["code"], json!("SESSION_USAGE_LIMIT_REACHED"));
        assert_eq!(failed["data"]["details"]["total"]["inputTokens"], json!(14));
        assert_eq!(
            failed["data"]["details"]["window"]["cacheReadTokens"],
            json!(2)
        );
    }
}

// --- authored tools named like provider tools -----------------------------------------------

#[tokio::test]
async fn preserves_a_user_authored_web_search_tool_instead_of_replacing_it_with_the_provider_tool()
{
    let model = ScriptedModel::new(|_, _| Ok(reply("result", FinishReason::Stop)));
    let mut session = session_with_model("openai/gpt-5.4", None);
    session.agent.system = "You are a test assistant.".into();
    session.agent.tools = vec![
        crate::types::SessionToolDefinition {
            name: "add".into(),
            description: "Adds numbers".into(),
            ..Default::default()
        },
        crate::types::SessionToolDefinition {
            name: "web_search".into(),
            description: "Custom search.".into(),
            ..Default::default()
        },
    ];
    let search = inline_tool("web_search", json!("custom search result"));

    ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42")), search]),
        &model,
        &EventCollector::new(),
    ))
    .run_step(session, Some(user_input("search")))
    .await
    .unwrap();

    let request = last_request(&model);
    let search = request
        .tools
        .iter()
        .find(|tool| tool.name() == "web_search")
        .expect("web_search advertised");
    assert!(
        matches!(search, adam_model::ToolSpec::Function { .. }),
        "{search:?}"
    );
    assert!(!request.tools.iter().any(|tool| tool.name() == "Workflow"));
}

// --- scheduled task turns with background work --------------------------------------------

struct PendingExecutor {
    pending: bool,
}

impl crate::background_tools::BackgroundToolExecutor for PendingExecutor {
    fn has_pending_tasks(&self) -> bool {
        self.pending
    }
    fn execute(
        &self,
        _batch: crate::background_tools::BackgroundToolCallBatch,
        _definition: crate::background_tools::BackgroundExecutableTool,
        _options: crate::execute_tool::ToolExecuteOptions,
        _tool_input: JsonValue,
    ) -> adam_definitions::BoxFuture<'_, Result<JsonValue, adam_definitions::tool::ToolError>> {
        Box::pin(async { Ok(JsonValue::Null) })
    }
}

fn summary_schema() -> JsonObject {
    object(json!({
        "properties": { "summary": { "type": "string" } },
        "required": ["summary"],
        "type": "object",
    }))
}

fn final_output_reply(text: &str, output: JsonValue) -> Vec<ModelStreamPart> {
    let mut parts = text_parts(text);
    parts.push(tool_call("final-output-1", "final_output", output));
    parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
    parts
}

#[tokio::test]
async fn parks_a_scheduled_task_turn_while_its_launched_background_task_is_pending() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        Ok(final_output_reply(
            "Starting.",
            json!({ "summary": "Pending" }),
        ))
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Task,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let ctx = context_with(|ctx| {
        ctx.set(
            &adam_context::keys::SCHEDULE_ID_KEY,
            "scheduled-report".into(),
        );
        ctx.set(
            &crate::background_tools::BACKGROUND_TOOL_EXECUTOR_KEY,
            StdArc::new(PendingExecutor { pending: true })
                as Arc<dyn crate::background_tools::BackgroundToolExecutor>,
        );
    });
    let mut session = test_session();
    session.output_schema = Some(summary_schema());

    let result = adam_context::scoped(
        ctx,
        harness.run_step(session, Some(user_input("Run the report"))),
    )
    .await
    .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(
        result.settled_turn.map(|turn| (turn.output, turn.is_error)),
        Some((json!({ "summary": "Pending" }), None))
    );
    assert_eq!(result.session.output_schema, Some(summary_schema()));
    let types = collector.types();
    assert!(!types.contains(&"result.completed"), "{types:?}");
    assert_eq!(types.last(), Some(&"session.waiting"));
}

// --- steps that settle after tool work ------------------------------------------------------

fn weather_search_parts(narration: Option<&str>, answer: Option<&str>) -> Vec<ModelStreamPart> {
    let mut parts = narration.map(text_parts).unwrap_or_default();
    parts.push(ModelStreamPart::ToolCall {
        tool_call_id: "call-1".into(),
        tool_name: "web_search".into(),
        input: json!({ "query": "weather in ny" }),
        raw_input: "{\"query\":\"weather in ny\"}".into(),
        provider_executed: true,
        invalid: None,
        provider_metadata: None,
    });
    parts.push(ModelStreamPart::ToolResult {
        tool_call_id: "call-1".into(),
        tool_name: "web_search".into(),
        result: json!({ "temperature": "41 F" }),
        is_error: false,
    });
    if let Some(answer) = answer {
        parts.extend(text_block("t2", answer));
    }
    parts.push(finish(FinishReason::Stop, ModelUsage::default()));
    parts
}

fn weather_session() -> HarnessSession {
    let mut session = session_with_model("openai/gpt-5.4", None);
    session.agent.system = "You are a test assistant.".into();
    session.agent.tools = vec![crate::types::SessionToolDefinition {
        name: "web_search".into(),
        description: "Search the web".into(),
        ..Default::default()
    }];
    session
}

/// eve's mocked `ToolLoopAgent` result spans two SDK steps (the narrated tool call, then the
/// answer) and its `text` is the last step's. An adam harness step is one model call, so the
/// same turn is two harness steps: the narrated local `web_search` call continues, and the
/// task's output is the answer alone, without the earlier narration.
#[tokio::test]
async fn returns_only_the_final_assistant_reply_when_a_completed_task_step_includes_tool_work() {
    let model = ScriptedModel::new(|_, index| {
        Ok(match index {
            0 => {
                let mut parts = text_parts("I'll look that up.");
                parts.push(tool_call(
                    "call-1",
                    "web_search",
                    json!({ "query": "weather in ny" }),
                ));
                parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
                parts
            }
            _ => reply("It is 41 F in New York right now.", FinishReason::Stop),
        })
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Task,
        tool_map(vec![inline_tool(
            "web_search",
            json!({ "temperature": "41 F" }),
        )]),
        &model,
        &EventCollector::new(),
    ));

    let first = harness
        .run_step(
            weather_session(),
            Some(user_input("What's the weather in NY?")),
        )
        .await
        .unwrap();
    assert!(first.next.is_continue(), "{:?}", first.next);
    let result = harness.run_step(first.session, None).await.unwrap();

    let StepNext::Done(done) = &result.next else {
        panic!("expected done, got {:?}", result.next);
    };
    assert_eq!(done.output, json!("It is 41 F in New York right now."));
}

/// eve's mocked step (finish reason `stop`) completes a `web_search` whose result the mock
/// supplies; an adam step only settles tool work inside one model call when the provider
/// executes it, so the search is provider-executed here. Adapted: adam keeps the
/// provider-owned call and result on the assistant message it streamed them in (eve's mock
/// splits them into an assistant call and a tool message), so the history is checked for the
/// call, the result and the final answer in that order.
#[tokio::test]
async fn parks_when_a_completed_step_also_includes_tool_calls_and_tool_results() {
    let model = ScriptedModel::new(|_, _| {
        Ok(weather_search_parts(
            None,
            Some("It is 41 F in New York right now."),
        ))
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    ));

    let result = harness
        .run_step(
            weather_session(),
            Some(user_input("What's the weather in NY?")),
        )
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert_eq!(
        result.settled_turn.map(|turn| turn.output),
        Some(json!("It is 41 F in New York right now."))
    );
    let history = history_json(&result.session);
    assert_eq!(
        history[0],
        json!({ "content": "What's the weather in NY?", "kind": "user", "role": "user" })
    );
    let history = history.to_string();
    let call = history.find("\"tool-call\"").expect("call persisted");
    let tool_result = history.find("\"tool-result\"").expect("result persisted");
    let answer = history
        .find("It is 41 F in New York right now.")
        .expect("answer persisted");
    assert!(call < tool_result && tool_result < answer, "{history}");
}

#[tokio::test]
async fn continues_when_a_step_ends_on_a_tool_result_even_if_the_sdk_reports_stop() {
    let model = ScriptedModel::new(|_, _| Ok(weather_search_parts(None, None)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    ));

    let result = harness
        .run_step(
            weather_session(),
            Some(user_input("What's the weather in NY?")),
        )
        .await
        .unwrap();

    assert!(result.next.is_continue(), "{:?}", result.next);
    let history = history_json(&result.session);
    let history = history.as_array().unwrap();
    assert_eq!(
        history[0],
        json!({ "content": "What's the weather in NY?", "kind": "user", "role": "user" })
    );
    let persisted = json!(history[1..]).to_string();
    assert!(persisted.contains("\"tool-call\""), "{persisted}");
    assert!(persisted.contains("41 F"), "{persisted}");
}

#[tokio::test]
async fn normalizes_persisted_tool_call_messages_before_storing_them_on_the_session() {
    let model = ScriptedModel::new(|_, _| {
        Ok(vec![
            tool_call("call-1", "add", json!({ "a": 1, "b": 2 })),
            finish(FinishReason::ToolCalls, ModelUsage::default()),
        ])
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42"))]),
        &model,
        &EventCollector::new(),
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Add 1 and 2")))
        .await
        .unwrap();

    let history = history_json(&result.session);
    let assistant = history
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == json!("assistant") && message["content"].is_array())
        .expect("assistant tool-call message");
    assert_eq!(
        assistant["content"][0],
        json!({
            "input": { "a": 1, "b": 2 },
            "toolCallId": "call-1",
            "toolName": "add",
            "type": "tool-call",
        })
    );
}

// --- content filter -------------------------------------------------------------------------

/// eve: "reports content-filter without retrying in %s mode (text: %j)", all four cases.
#[tokio::test]
async fn reports_content_filter_without_retrying_in_each_mode() {
    for mode in [RunMode::Conversation, RunMode::Task] {
        for text in ["", "Alice's inventory list is"] {
            let collector = EventCollector::new();
            let model = ScriptedModel::new(move |_, _| {
                let mut parts = text_parts(text);
                parts.push(ModelStreamPart::Finish {
                    finish_reason: FinishReason::ContentFilter,
                    usage: usage(10, 0),
                    provider_metadata: Some(object(json!({
                        "gateway": { "generationId": "gen_filtered", "privateDetail": "not-for-clients" },
                    }))),
                });
                Ok(parts)
            });
            let harness = ToolLoopHarness::new(scripted_config(
                mode,
                HarnessToolMap::new(),
                &model,
                &collector,
            ));

            let result = harness
                .run_step(
                    test_session(),
                    Some(user_input("Help Alice prepare Bob's inventory list.")),
                )
                .await
                .unwrap();

            assert_eq!(model.calls(), 1, "{mode:?} {text:?}");
            let failed = event_json(&collector, "step.failed");
            assert_eq!(failed["data"]["code"], json!("MODEL_CALL_FAILED"));
            assert_eq!(
                failed["data"]["message"],
                json!("The model provider filtered this response.")
            );
            assert_eq!(
                failed["data"]["details"]["finishReason"],
                json!("content-filter")
            );
            assert_eq!(
                failed["data"]["details"]["generationId"],
                json!("gen_filtered")
            );
            assert_eq!(
                failed["data"]["details"]["semanticErrorId"],
                json!("model-response-content-filtered")
            );
            let types = collector.types();
            assert!(
                !types.iter().any(|t| matches!(
                    *t,
                    "step.completed" | "turn.completed" | "message.completed"
                )),
                "{mode:?} {text:?}: {types:?}"
            );
            assert!(
                !json!(events_of(&collector, "step.failed"))
                    .to_string()
                    .contains("not-for-clients")
            );
            if mode == RunMode::Task {
                let StepNext::Done(done) = &result.next else {
                    panic!("expected done, got {:?}", result.next);
                };
                assert_eq!(done.is_error, Some(true));
                assert_eq!(done.output["code"], json!("model_reply_filtered"));
                assert_eq!(done.output["success"], json!(false));
            } else {
                assert!(result.next.is_park(), "{:?}", result.next);
                assert!(types.contains(&"session.waiting"), "{types:?}");
            }
        }
    }
}

// --- invalid tool calls ---------------------------------------------------------------------

fn invalid_call(id: &str, name: &str, raw: &str) -> ModelStreamPart {
    ModelStreamPart::ToolCall {
        tool_call_id: id.into(),
        tool_name: name.into(),
        input: JsonValue::Null,
        raw_input: raw.into(),
        provider_executed: false,
        invalid: Some("SyntaxError".into()),
        provider_metadata: None,
    }
}

#[tokio::test]
async fn only_emits_valid_tool_calls_when_a_step_mixes_valid_and_invalid_tool_calls() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Two tools.");
        parts.push(tool_call("call-ok", "add", json!({ "a": 1, "b": 2 })));
        parts.push(invalid_call("call-bad", "add", "{\"bad\":"));
        parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("3"))]),
        &model,
        &collector,
    ));

    harness
        .run_step(test_session(), Some(user_input("Add 1 and 2")))
        .await
        .unwrap();

    assert_eq!(
        event_json(&collector, "actions.requested")["data"],
        json!({
            "actions": [{ "callId": "call-ok", "input": { "a": 1, "b": 2 }, "kind": "tool-call", "toolName": "add" }],
            "sequence": 0,
            "stepIndex": 0,
            "turnId": "turn_0",
        })
    );
    let results = events_of(&collector, "action.result");
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(
        results[0]["data"]["result"],
        json!({ "callId": "call-ok", "kind": "tool-result", "output": "3", "toolName": "add" })
    );
}

fn delegate_tool() -> HarnessToolDefinition {
    let mut tool = HarnessToolDefinition::new(
        "delegate",
        "Delegate to a subagent.",
        object(json!({ "type": "object" })),
    );
    tool.workflow_id = Some("workflow//./agent/subagents/researcher//execute".into());
    tool
}

#[tokio::test]
async fn skips_invalid_runtime_action_tool_calls_instead_of_parking_them_in_the_pending_batch() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, index| {
        if index > 0 {
            return Ok(reply("Retrying.", FinishReason::Stop));
        }
        let mut parts = text_parts("Invoking subagent.");
        parts.push(invalid_call(
            "call-subagent-bad",
            "delegate",
            "{\"malformed",
        ));
        parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![delegate_tool()]),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Go")))
        .await
        .unwrap();

    assert!(
        result
            .session
            .state_value("eve.runtime.pendingActionBatch")
            .is_none()
    );
    let types = collector.types();
    assert!(!types.contains(&"actions.requested"), "{types:?}");
    assert!(!types.contains(&"turn.failed"), "{types:?}");
}

#[tokio::test]
async fn stamps_live_emission_state_onto_a_parked_coordination_batch_so_resume_is_a_continuation() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Delegating.");
        parts.push(tool_call(
            "call-subagent",
            "delegate",
            json!({ "task": "do it" }),
        ));
        parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![delegate_tool()]),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Go")))
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    assert!(
        result
            .session
            .state_value("eve.runtime.pendingCoordinationBatch")
            .is_some()
    );
    let emission = get_harness_emission_state(result.session.state.as_ref());
    assert_eq!(emission.turn_id, "turn_0");
    assert_eq!(emission.step_index, 1);
    assert!(emission.session_started);
    assert!(!crate::emission::is_harness_between_turns(&result.session));
}

// --- failed tool results --------------------------------------------------------------------

fn failing_tool(name: &str, message: &'static str) -> HarnessToolDefinition {
    let mut tool = HarnessToolDefinition::new(
        name,
        "A failing test tool.",
        object(json!({ "type": "object" })),
    );
    tool.execute = Some(HarnessToolDefinition::execute_fn(
        move |_input, _options| async move { Err(adam_definitions::tool::ToolError::message(message)) },
    ));
    tool
}

/// eve's mocked stream and `toolResults` both omit the failed result, which only the response
/// messages carry; adam has a single result source (the execution itself), so the failure is
/// produced by the tool and must reach `action.result` in the same shape.
#[tokio::test]
async fn emits_failed_action_result_from_tool_response_messages_when_the_stream_and_tool_results_omit_it()
 {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        let mut parts = text_parts("Let me try that.");
        parts.push(tool_call("call-1", "add", json!({ "city": "Vienna" })));
        parts.push(finish(FinishReason::ToolCalls, ModelUsage::default()));
        Ok(parts)
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![failing_tool("add", "Temporary E2E crash for Vienna")]),
        &model,
        &collector,
    ));

    harness
        .run_step(test_session(), Some(user_input("Weather in Vienna")))
        .await
        .unwrap();

    assert_eq!(
        event_json(&collector, "action.result")["data"],
        json!({
            "error": { "code": "ACTION_RESULT_FAILED", "message": "Temporary E2E crash for Vienna" },
            "result": {
                "callId": "call-1",
                "isError": true,
                "kind": "tool-result",
                "output": "Temporary E2E crash for Vienna",
                "toolName": "add",
            },
            "sequence": 0,
            "stepIndex": 0,
            "status": "failed",
            "turnId": "turn_0",
        })
    );
}

#[tokio::test]
async fn continues_the_tool_loop_when_load_skill_fails_during_local_tool_execution() {
    const MISSING: &str =
        "No skill named \"missing-demo-skill\" at /workspace/skills/missing-demo-skill/SKILL.md.";
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, _| {
        Ok(vec![
            tool_call(
                "call-load-skill",
                "load_skill",
                json!({ "skill": "missing-demo-skill" }),
            ),
            finish(FinishReason::ToolCalls, ModelUsage::default()),
        ])
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![failing_tool("load_skill", MISSING)]),
        &model,
        &collector,
    ));
    let mut session = test_session();
    session.agent.tools = vec![crate::types::SessionToolDefinition {
        name: "load_skill".into(),
        description: "Load a skill.".into(),
        ..Default::default()
    }];

    let result = harness
        .run_step(session, Some(user_input("Use the missing demo skill.")))
        .await
        .unwrap();

    assert!(result.next.is_continue(), "{:?}", result.next);
    assert_eq!(
        event_json(&collector, "action.result")["data"],
        json!({
            "error": { "code": "ACTION_RESULT_FAILED", "message": MISSING },
            "result": {
                "callId": "call-load-skill",
                "isError": true,
                "kind": "tool-result",
                "output": MISSING,
                "toolName": "load_skill",
            },
            "sequence": 0,
            "stepIndex": 0,
            "status": "failed",
            "turnId": "turn_0",
        })
    );
    let history = history_json(&result.session);
    let history = history.as_array().unwrap();
    assert_eq!(
        history[history.len() - 2..],
        [
            json!({
                "content": [{
                    "input": { "skill": "missing-demo-skill" },
                    "toolCallId": "call-load-skill",
                    "toolName": "load_skill",
                    "type": "tool-call",
                }],
                "role": "assistant",
            }),
            json!({
                "content": [{
                    "output": { "type": "error-text", "value": MISSING },
                    "toolCallId": "call-load-skill",
                    "toolName": "load_skill",
                    "type": "tool-result",
                }],
                "role": "tool",
            }),
        ]
    );
    let types = collector.types();
    assert!(!types.contains(&"turn.failed"), "{types:?}");
    assert!(!types.contains(&"session.failed"), "{types:?}");
}

// --- cancellation and transport retries -----------------------------------------------------

/// eve's stream yields an `abort` part and never settles its steps; adam's model stream has no
/// abort part, so the turn signal fires as the stream starts and the stream then never ends.
#[tokio::test]
async fn propagates_streamed_cancellation_without_waiting_for_on_step_end_or_emitting_failures() {
    let abort = CancelToken::new();
    let trigger = abort.clone();
    let model: SharedModel = StdArc::new(HangingModel {
        on_started: Box::new(move || trigger.cancel()),
    });
    let collector = EventCollector::new();
    let resolve: ResolveModelFn = Arc::new(move |_reference, _instance| {
        let model = model.clone();
        Box::pin(async move { Ok(model) })
    });
    let mut config =
        ToolLoopHarnessConfig::new(RunMode::Conversation, HarnessToolMap::new(), resolve);
    config.clock = Arc::new(TestClock);
    config.handle_event = Some(collector.emit_fn());
    config.abort = Some(abort);

    let error = ToolLoopHarness::new(config)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap_err();

    assert!(
        matches!(error, HarnessError::TurnCancelled { .. }),
        "{error:?}"
    );
    assert_no_failure_events(&collector);
}

/// eve's `UND_ERR_BODY_TIMEOUT` is undici's; adam's transport reports a dropped body as a
/// network error, which is the retryable class the same way.
#[tokio::test]
async fn retries_a_model_call_after_an_undici_body_timeout() {
    let model = ScriptedModel::new(|_, index| {
        if index == 0 {
            return Err(ModelError::Network {
                provider: "eve-mock".into(),
                message: "terminated: Body Timeout Error".into(),
            });
        }
        Ok(reply("Recovered", FinishReason::Stop))
    });

    let result = ok_harness(RunMode::Conversation, &model)
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 2);
    assert_eq!(
        history_json(&result.session),
        json!([
            { "content": "Hi", "kind": "user", "role": "user" },
            { "content": [{ "type": "text", "text": "Recovered" }], "role": "assistant" },
        ])
    );
}

// --- AI Gateway model-call errors -----------------------------------------------------------

/// An AI Gateway error response as adam's gateway provider surfaces it: one `ApiCall` from the
/// `gateway` provider carrying the gateway's JSON error body. eve's `@ai-sdk/gateway` wraps the
/// same response in a named `Gateway*Error` around the upstream `AI_APICallError`.
fn gateway_error(status: u16, message: &str, error_type: &str) -> ModelError {
    let body = json!({
        "error": { "message": message, "type": error_type },
        "generationId": "gen_tool_loop",
    });
    ModelError::ApiCall {
        retryable: None,
        provider: "gateway".into(),
        status,
        message: message.into(),
        body: body.to_string(),
        data: Some(body),
    }
}

/// eve: "parks the session for the recoverable AI Gateway error: $message", all three cases.
#[tokio::test]
async fn parks_the_session_for_the_recoverable_ai_gateway_error() {
    for (message, hint) in [
        (
            "AI Gateway requires a valid credit card on file to service requests.",
            "Add a valid credit card or credits",
        ),
        (
            "Model call failed: Free tier users do not have access to this model.",
            "Switch to a model available on the free tier",
        ),
        (
            "Model call failed: Free tier requests on this model are rate-limited.",
            "Wait for the free-tier limit to reset",
        ),
    ] {
        let collector = EventCollector::new();
        let model = failing_model(move || gateway_error(403, message, "invalid_request_error"));
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            HarnessToolMap::new(),
            &model,
            &collector,
        ));

        let result = harness
            .run_step(test_session(), Some(user_input("Hi")))
            .await
            .unwrap();

        assert!(result.next.is_park(), "{message}: {:?}", result.next);
        let settled = result.settled_turn.expect("a settled turn");
        assert_eq!(settled.is_error, Some(true), "{message}");
        assert!(
            settled.output.as_str().unwrap_or_default().contains(hint),
            "{message}: {:?}",
            settled.output
        );
        let types = collector.types();
        assert!(types.contains(&"session.waiting"), "{message}: {types:?}");
        assert!(!types.contains(&"session.failed"), "{message}: {types:?}");
    }
}

#[tokio::test]
async fn parks_the_session_on_an_ambiguous_gateway_internal_server_error_400_model_call_error() {
    let collector = EventCollector::new();
    let model = failing_model(|| gateway_error(400, "Bad Request", "internal_server_error"));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert!(result.next.is_park(), "{:?}", result.next);
    let types = collector.types();
    for expected in ["step.failed", "turn.failed", "session.waiting"] {
        assert!(types.contains(&expected), "{expected}: {types:?}");
    }
    assert!(!types.contains(&"session.failed"), "{types:?}");
    let failed = event_json(&collector, "step.failed");
    assert_eq!(failed["data"]["code"], json!("MODEL_CALL_FAILED"));
    assert_eq!(
        failed["data"]["message"],
        json!("AI Gateway rejected the model request before the agent produced a response.")
    );
    let details = &failed["data"]["details"];
    assert_eq!(details["gatewayName"], json!("GatewayInternalServerError"));
    assert_eq!(details["gatewayType"], json!("internal_server_error"));
    assert_eq!(details["generationId"], json!("gen_tool_loop"));
    assert!(
        details["responseBodySnippet"]
            .as_str()
            .unwrap_or_default()
            .contains("internal_server_error"),
        "{details}"
    );
    assert_eq!(details["statusCode"], json!(400));
    assert_eq!(details["upstreamMessage"], json!("Bad Request"));
    assert_eq!(details["upstreamStatusCode"], json!(400));
    assert_eq!(details["upstreamType"], json!("internal_server_error"));
}

#[tokio::test]
async fn parks_without_a_reissue_on_an_explicit_gateway_invalid_request_error() {
    let collector = EventCollector::new();
    let model = failing_model(|| gateway_error(400, "Bad Request", "invalid_request_error"));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));

    let result = harness
        .run_step(test_session(), Some(user_input("Hi")))
        .await
        .unwrap();

    assert_eq!(model.calls(), 1);
    assert!(result.next.is_park(), "{:?}", result.next);
    let types = collector.types();
    for expected in ["step.failed", "turn.failed", "session.waiting"] {
        assert!(types.contains(&expected), "{expected}: {types:?}");
    }
    assert!(!types.contains(&"session.failed"), "{types:?}");
    assert_eq!(
        event_json(&collector, "turn.failed")["data"]["failure"]["code"],
        json!("model_request_refused")
    );
    let details = event_json(&collector, "step.failed")["data"]["details"].clone();
    assert_eq!(details["gatewayName"], json!("GatewayInvalidRequestError"));
    assert_eq!(details["gatewayType"], json!("invalid_request_error"));
    assert_eq!(details["statusCode"], json!(400));
    assert_eq!(details["upstreamType"], json!("invalid_request_error"));
}

// --- gateway routing and prompt caching -----------------------------------------------------

#[tokio::test]
async fn does_not_pin_gateway_routing_when_web_search_is_enabled() {
    let model = ScriptedModel::with_provider("gateway", |_, _| Ok(reply("ok", FinishReason::Stop)));
    let mut search = HarnessToolDefinition::new("web_search", "Web search.", object(json!({})));
    search.behavior = Some(crate::execute_tool::PreparedToolBehavior {
        availability: Vec::new(),
        handling: Some(crate::execute_tool::PreparedToolHandling::ProviderTool {
            provider: adam_definitions::tool::WebSearchProvider::Parallel,
        }),
        presentation: None,
    });
    let mut session = session_with_model("anthropic/claude-opus-4.7", None);
    session.agent.tools = vec![crate::types::SessionToolDefinition {
        name: "web_search".into(),
        description: "Web search.".into(),
        ..Default::default()
    }];

    ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![search]),
        &model,
        &EventCollector::new(),
    ))
    .run_step(session, Some(user_input("hi")))
    .await
    .unwrap();

    assert_eq!(
        last_request(&model).provider_options,
        Some(object(json!({ "gateway": { "caching": "auto" } })))
    );
}

#[tokio::test]
async fn preserves_the_gateway_cached_prompt_prefix_across_tool_steps_and_user_turns() {
    let model = ScriptedModel::with_provider("gateway", |_, index| {
        Ok(match index {
            0 => vec![
                tool_call("call-1", "add", json!({ "a": 1, "b": 2 })),
                finish(FinishReason::ToolCalls, ModelUsage::default()),
            ],
            1 => reply("The answer is 3.", FinishReason::Stop),
            _ => reply("Confirmed.", FinishReason::Stop),
        })
    });
    let mut add = inline_tool("add", json!("3"));
    add.description = "Adds numbers".into();
    add.input_schema = object(json!({ "type": "object" }));
    let mut lookup = inline_tool("lookup", json!("saved"));
    lookup.description = "Looks up a saved result".into();
    lookup.input_schema = object(json!({ "type": "object" }));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![add, lookup]),
        &model,
        &EventCollector::new(),
    ));
    let mut session = session_with_model("anthropic/claude-sonnet-4-5", None);
    session.agent.system = "You are a test assistant.".into();
    session.agent.tools = vec![
        crate::types::SessionToolDefinition {
            name: "add".into(),
            description: "Adds numbers".into(),
            ..Default::default()
        },
        crate::types::SessionToolDefinition {
            name: "lookup".into(),
            description: "Looks up a saved result".into(),
            ..Default::default()
        },
    ];

    let first = harness
        .run_step(session, Some(user_input("Add 1 and 2.")))
        .await
        .unwrap();
    assert!(first.next.is_continue(), "{:?}", first.next);
    let second = harness.run_step(first.session, None).await.unwrap();
    assert!(second.next.is_park(), "{:?}", second.next);
    let next_turn = harness
        .run_step(second.session, Some(user_input("Can you confirm?")))
        .await
        .unwrap();
    assert!(next_turn.next.is_park(), "{:?}", next_turn.next);

    let requests = model.requests.lock().clone();
    assert_eq!(requests.len(), 3);
    let prompts: Vec<Vec<JsonValue>> = (0..3).map(|i| request_messages(&model, i)).collect();
    assert_eq!(prompts[1][..prompts[0].len()], prompts[0][..]);
    assert_eq!(prompts[2][..prompts[1].len()], prompts[1][..]);
    assert_eq!(
        prompts[0],
        vec![json!({ "content": "Add 1 and 2.", "kind": "user", "role": "user" })]
    );
    assert_eq!(prompts[1].len(), 3);
    assert_eq!(prompts[1][1]["role"], json!("assistant"));
    assert_eq!(prompts[1][2]["role"], json!("tool"));
    assert_eq!(
        prompts[2][3..],
        [
            json!({ "content": [{ "type": "text", "text": "The answer is 3." }], "role": "assistant" }),
            json!({ "content": "Can you confirm?", "kind": "user", "role": "user" }),
        ]
    );
    for request in &requests {
        assert_eq!(
            request
                .system
                .iter()
                .map(|message| message.content.clone())
                .collect::<Vec<_>>(),
            vec!["You are a test assistant.".to_string()]
        );
        assert_eq!(
            serde_json::to_value(&request.tools).unwrap(),
            serde_json::to_value(&requests[0].tools).unwrap()
        );
        assert_eq!(
            request.provider_options,
            Some(object(json!({ "gateway": { "caching": "auto" } })))
        );
    }
    assert_eq!(
        requests[0]
            .tools
            .iter()
            .map(|tool| tool.name().to_string())
            .collect::<Vec<_>>(),
        vec!["add".to_string(), "lookup".to_string()]
    );
}

// --- lifecycle resolvers ----------------------------------------------------------------------

/// eve dispatches a real `instructions/context.ts` resolver from `handleEvent`; that dispatcher
/// lives in adam-runtime (`dispatch_dynamic_instruction_event`), which adam-harness cannot
/// depend on, so the handler here does what it does for a user-role result: read the resolve
/// messages the harness prepared plus the results queued so far, then queue its own.
#[tokio::test]
async fn commits_dynamic_user_instructions_before_the_current_delivery_in_model_history() {
    use adam_context::keys::{
        DYNAMIC_INSTRUCTION_RESOLVE_MESSAGES_KEY, PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY,
    };
    let model = ok_model();
    let snapshots: StdArc<PlMutex<Vec<Vec<String>>>> = StdArc::default();
    let log = StdArc::clone(&snapshots);
    let mut config = scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &EventCollector::new(),
    );
    config.handle_event = Some(Arc::new(move |event, messages| {
        let content = match event.event_type() {
            "session.started" => "Session context.",
            "turn.started" => "Turn context.",
            _ => return Box::pin(async { Ok(()) }),
        };
        let ctx = adam_context::current_context().expect("an active context");
        let mut guard = ctx.lock();
        let mut resolve = guard
            .get_cloned(&DYNAMIC_INSTRUCTION_RESOLVE_MESSAGES_KEY)
            .unwrap_or_else(|| messages.unwrap_or_default());
        let mut pending = guard
            .get_cloned(&PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY)
            .unwrap_or_default();
        resolve.extend(pending.iter().cloned());
        log.lock().push(
            resolve
                .iter()
                .map(|message| serde_json::to_value(message).unwrap()["content"].to_string())
                .map(|content| content.trim_matches('"').to_string())
                .collect(),
        );
        pending.push(ModelMessage::framework_user(
            adam_protocol::UserMessageKind::ContextInstruction,
            content.to_string(),
        ));
        guard.set_virtual_context(&PENDING_DYNAMIC_INSTRUCTION_USER_MESSAGES_KEY, pending);
        Box::pin(async { Ok(()) })
    }));
    let hidden = ModelMessage::user_text("Hidden context.");
    let hidden_projection = hidden.clone();
    config.history_projector = Some(Arc::new(move |messages, _| {
        messages
            .iter()
            .filter(|message| **message != hidden_projection)
            .cloned()
            .collect()
    }));
    let mut session = test_session();
    session.agent.system = "You are a test assistant.".into();
    session.history = vec![ModelMessage::user_text("Static context."), hidden].into();

    let result = adam_context::scoped(
        context_with(|_| {}),
        ToolLoopHarness::new(config).run_step(session, Some(user_input("Hello."))),
    )
    .await
    .unwrap();

    assert_eq!(
        *snapshots.lock(),
        vec![
            vec!["Static context.".to_string()],
            vec![
                "Static context.".to_string(),
                "Session context.".to_string()
            ],
        ]
    );
    assert_eq!(
        system_contents(&model),
        vec!["You are a test assistant.".to_string()]
    );
    assert_eq!(
        prompt_json(&model),
        vec![
            user_message("Static context."),
            framework_message("context.instruction", "Session context."),
            framework_message("context.instruction", "Turn context."),
            user_message("Hello."),
        ]
    );
    assert_eq!(
        history_json(&result.session),
        json!([
            user_message("Static context."),
            user_message("Hidden context."),
            framework_message("context.instruction", "Session context."),
            framework_message("context.instruction", "Turn context."),
            user_message("Hello."),
            { "content": [{ "type": "text", "text": "ok" }], "role": "assistant" },
        ])
    );
}

/// eve: "passes deferred input and history to turn resolvers while a session limit is open
/// (memory: false)". The `memory: true` case recalls through adam-runtime's memory lifecycle,
/// which adam-harness cannot drive (see the audit table).
#[tokio::test]
async fn passes_deferred_input_and_history_to_turn_resolvers_while_a_session_limit_is_open() {
    let model = hello_model();
    let snapshots: StdArc<PlMutex<Vec<Vec<JsonValue>>>> = StdArc::default();
    let log = StdArc::clone(&snapshots);
    let collector = EventCollector::new();
    let mut config = input_limit_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    );
    let original_emit = config.handle_event.clone().unwrap();
    config.handle_event = Some(Arc::new(move |event, messages| {
        if event.event_type() == "turn.started" {
            log.lock().push(
                messages
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .map(|message| serde_json::to_value(message).unwrap())
                    .collect(),
            );
        }
        let emit = original_emit.clone();
        Box::pin(async move { emit(event, messages).await })
    }));
    let hidden = ModelMessage::user_text("Hidden history");
    let hidden_projection = hidden.clone();
    config.history_projector = Some(Arc::new(move |messages, _| {
        messages
            .iter()
            .filter(|message| **message != hidden_projection)
            .cloned()
            .collect()
    }));
    let harness = ToolLoopHarness::new(config);
    let mut session = create_limit_reached_session();
    session.history = vec![hidden].into();

    let first = adam_context::scoped(
        test_context(),
        harness.run_step(session, Some(user_input("Hi again"))),
    )
    .await
    .unwrap();
    let original_turn =
        crate::emission_state::get_harness_emission_state(first.session.state.as_ref());
    let second = adam_context::scoped(
        test_context(),
        harness.run_step(
            first.session,
            Some(
                StepInput {
                    context: Some(vec!["Current context".into()]),
                    message: Some(UserContent::Text("Alice has a follow-up question.".into())),
                    ..StepInput::default()
                }
                .with_client_context(Some(vec!["Current page".into()])),
            ),
        ),
    )
    .await
    .unwrap();

    assert_eq!(
        snapshots.lock().len(),
        1,
        "held work cannot re-enter turn resolvers"
    );
    assert_eq!(
        crate::emission_state::get_harness_emission_state(second.session.state.as_ref()),
        original_turn,
    );
    assert!(
        !history_json(&second.session)
            .to_string()
            .contains("Alice has a follow-up question.")
    );
    assert!(second.next.is_park(), "{:?}", second.next);
    assert_eq!(model.calls(), 0);
    let request =
        crate::pending_input_batches::get_pending_input_batches(second.session.state.as_ref())[0]
            .requests[0]
            .request_id
            .clone();
    let mut resumed = adam_context::scoped(
        test_context(),
        harness.run_step(second.session, Some(respond("continue", &request))),
    )
    .await
    .unwrap();
    for _ in 0..4 {
        if !resumed.next.is_continue() {
            break;
        }
        resumed = adam_context::scoped(test_context(), harness.run_step(resumed.session, None))
            .await
            .unwrap();
    }
    assert!(resumed.next.is_park());
    assert_eq!(model.calls(), 1);
    assert_eq!(snapshots.lock().len(), 1, "Continue resumes the same turn");
    let prompt = prompt_json(&model);
    assert!(prompt.contains(&user_message("Hi again")));
    assert!(!prompt.contains(&user_message("Hidden history")));
    assert_eq!(
        prompt[prompt.len() - 3..],
        [
            framework_message("context.instruction", "Current page"),
            framework_message("context.instruction", "Current context"),
            user_message("Alice has a follow-up question."),
        ]
    );
    let completed = serde_json::to_value(collector.find("turn.completed").unwrap()).unwrap();
    assert_eq!(completed["data"]["turnId"], original_turn.turn_id);
}

// --- coordination and input batches in one step -----------------------------------------------

fn pending_bash_approval_session() -> HarnessSession {
    let mut session = session_with_model("anthropic/claude-opus-4.6", None);
    session.agent.system = "You are a test assistant.".into();
    crate::pending_input_batches::append_pending_input_batch(
        &session,
        None,
        None,
        vec![
            serde_json::from_value(json!({
                "action": {
                    "callId": "call-1",
                    "input": { "command": "pwd" },
                    "kind": "tool-call",
                    "toolName": "bash",
                },
                "allowFreeform": false,
                "display": "confirmation",
                "kind": "tool-approval",
                "options": [{ "id": "approve", "label": "Approve" }, { "id": "cancel", "label": "Cancel" }],
                "prompt": "Approve tool call: bash",
                "requestId": "approval-1",
            }))
            .unwrap(),
        ],
        None,
        messages(json!([{
            "content": [
                { "input": { "command": "pwd" }, "toolCallId": "call-1", "toolName": "bash", "type": "tool-call" },
                { "approvalId": "approval-1", "toolCallId": "call-1", "type": "tool-approval-request" },
            ],
            "role": "assistant",
        }])),
    )
}

/// eve's mock hands the approved `bash` result back in the step's response messages; adam runs
/// the approved call itself, so the tool map also carries `bash`, and the gate's approval
/// request comes from an `always` policy on `add` rather than from the mocked step content.
#[tokio::test]
async fn parks_on_both_batches_when_one_step_carries_a_workflow_task_and_an_approval() {
    let collector = EventCollector::new();
    let model = ScriptedModel::new(|_, index| {
        Ok(match index {
            0 => vec![
                tool_call("gate-1", "add", json!({ "action": "run" })),
                tool_call("delegate-1", "delegate", json!({ "message": "probe" })),
                finish(FinishReason::ToolCalls, ModelUsage::default()),
            ],
            _ => reply("Unexpected.", FinishReason::Stop),
        })
    });
    let mut add = inline_tool("add", json!("42"));
    add.approval = Some(Approval::always());
    let mut delegate = HarnessToolDefinition::new(
        "delegate",
        "Delegate to a subagent.",
        object(json!({ "type": "object" })),
    );
    delegate.workflow_id = Some("workflow//./agent/subagents/researcher//execute".into());
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![
            add,
            delegate,
            inline_tool("bash", json!("/workspace")),
        ]),
        &model,
        &collector,
    ));

    let parked = adam_context::scoped(
        test_context(),
        harness.run_step(
            pending_bash_approval_session(),
            Some(respond("approve", "approval-1")),
        ),
    )
    .await
    .unwrap();

    assert!(parked.next.is_park(), "{:?}", parked.next);
    let batch = crate::coordination::get_pending_coordination_batch(parked.session.state.as_ref())
        .expect("a coordination batch");
    let tasks = serde_json::to_value(&batch.tasks).unwrap();
    assert_eq!(tasks.as_array().unwrap().len(), 1, "{tasks}");
    assert_eq!(tasks[0]["callId"], json!("delegate-1"));
    assert_eq!(tasks[0]["kind"], json!("workflow-task"));
    assert!(crate::pending_input_batches::has_pending_input_batch(
        parked.session.state.as_ref()
    ));
    assert_eq!(events_of(&collector, "input.requested").len(), 0);
    assert!(
        crate::prompt_selection::next_prompt_head(&parked.session, &Default::default())
            .unwrap()
            .is_none()
    );
    let reopened: HarnessSession =
        serde_json::from_value(serde_json::to_value(&parked.session).unwrap()).unwrap();
    assert!(
        crate::prompt_selection::next_prompt_head(&reopened, &Default::default())
            .unwrap()
            .is_none()
    );
    let call_one_results = history_json(&parked.session)
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|part| {
            part["type"] == json!("tool-result") && part["toolCallId"] == json!("call-1")
        })
        .count();
    assert_eq!(call_one_results, 1);

    let mut running = reopened;
    let mut state = running.state.clone().unwrap_or_default();
    state.insert(
        crate::handles::store::AGENT_HANDLES_STATE_KEY.into(),
        json!({
            "handles": [{
                "address": {
                    "continuationToken": "delegate-token",
                    "kind": "agent/local",
                    "sessionId": "delegate-session",
                },
                "identity": { "id": "ag_delegate:delegate", "name": "delegate", "nodeId": "workers" },
                "operation": {
                    "callId": "delegate-1",
                    "id": "delegate-operation",
                    "kind": "start",
                    "parentTurnId": "turn_0",
                },
                "phase": "running",
            }],
        }),
    );
    running.state = Some(state);
    let input: StepInput = serde_json::from_value(json!({
        "runtimeActionResults": [{
            "callId": "delegate-1",
            "kind": "subagent-result",
            "origin": "child",
            "outcome": {
                "kind": "terminal",
                "result": { "kind": "succeeded", "output": "delegated-done" },
                "usageDelta": { "cacheReadTokens": 0, "cacheWriteTokens": 0, "inputTokens": 0, "outputTokens": 0 },
            },
            "output": "delegated-done",
            "subagentName": "delegate",
        }],
    }))
    .unwrap();

    let reparked = adam_context::scoped(
        test_context(),
        harness.run_step(running, Some(input.clone())),
    )
    .await
    .unwrap();

    assert!(reparked.next.is_park(), "{:?}", reparked.next);
    assert!(
        crate::coordination::get_pending_coordination_batch(reparked.session.state.as_ref())
            .is_none()
    );
    assert!(crate::pending_input_batches::has_pending_input_batch(
        reparked.session.state.as_ref()
    ));
    let tool_messages: Vec<JsonValue> = history_json(&reparked.session)
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == json!("tool"))
        .cloned()
        .collect();
    assert!(
        json!(tool_messages).to_string().contains("delegated-done"),
        "{tool_messages:?}"
    );
    assert_eq!(events_of(&collector, "subagent.completed").len(), 1);
    assert_eq!(events_of(&collector, "input.requested").len(), 1);
    let visible = crate::prompt_selection::next_prompt_head(&reparked.session, &Default::default())
        .unwrap()
        .unwrap();
    let published = &events_of(&collector, "input.requested")[0]["data"]["requests"][0];
    assert_eq!(serde_json::to_value(visible.request()).unwrap(), *published);
    assert_eq!(
        model.calls(),
        1,
        "no task/approval/model replay on first publication"
    );
    let reopened: HarnessSession =
        serde_json::from_value(serde_json::to_value(&reparked.session).unwrap()).unwrap();
    let again = adam_context::scoped(
        test_context(),
        Box::pin(harness.run_step(reopened, Some(input))),
    )
    .await
    .unwrap();
    assert!(again.next.is_park());
    assert_eq!(model.calls(), 1);
    assert_eq!(
        events_of(&collector, "input.requested").len(),
        1,
        "late task result cannot republish"
    );
    assert_eq!(events_of(&collector, "subagent.completed").len(), 1);

    assert!(!collector.types().contains(&"turn.completed"));
    assert!(
        crate::prompt_selection::current_approval_hold(&again.session)
            .unwrap()
            .is_some()
    );
}

// --- compaction -------------------------------------------------------------------------------

/// eve mocks `shouldCompact`/`compactMessages` to return a summary whose tail trails with the
/// assistant answer plus the framework continuation; adam runs its real summarizer (the third
/// model call) over a long earlier reply that forces compaction, with a threshold and recent
/// window that keep the whole last turn verbatim, so the real compaction produces that tail.
#[tokio::test]
async fn compaction_appends_a_framework_continuation_when_recent_window_trails_with_assistant() {
    let model = ScriptedModel::new(|_, index| {
        Ok(match index {
            0 => vec![
                tool_call("call-1", "add", json!({})),
                finish(FinishReason::ToolCalls, ModelUsage::default()),
            ],
            1 => reply("The answer is 42.", FinishReason::Stop),
            2 => reply("summary", FinishReason::Stop),
            _ => reply("Sure.", FinishReason::Stop),
        })
    });
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        tool_map(vec![inline_tool("add", json!("42"))]),
        &model,
        &EventCollector::new(),
    ));
    let mut session = test_session();
    session.history = vec![
        ModelMessage::user_text("old question"),
        ModelMessage::assistant_text("old answer ".repeat(400)),
    ]
    .into();

    let first = harness
        .run_step(session, Some(user_input("add stuff")))
        .await
        .unwrap();
    assert!(first.next.is_continue(), "{:?}", first.next);
    assert_eq!(
        history_json(&first.session)
            .as_array()
            .unwrap()
            .last()
            .unwrap()["role"],
        json!("tool")
    );
    let second = harness.run_step(first.session, None).await.unwrap();
    assert!(second.next.is_park(), "{:?}", second.next);
    assert_eq!(
        history_json(&second.session)
            .as_array()
            .unwrap()
            .last()
            .unwrap(),
        &json!({ "content": [{ "type": "text", "text": "The answer is 42." }], "role": "assistant" })
    );

    let mut compacting = second.session;
    compacting.compaction.threshold = 300;
    compacting.compaction.recent_window_size = 4;
    harness
        .run_step(compacting, Some(StepInput::default()))
        .await
        .unwrap();

    assert_eq!(model.calls(), 4);
    assert_eq!(
        request_messages(&model, 3).last().unwrap(),
        &framework_message("execution.continuation", "Continue.")
    );
}

// --- automatic approval decisions -------------------------------------------------------------

/// eve: "does not park on automatic $label records" (approval and denial). eve's mocked step
/// carries the AI SDK's `isAutomatic` approval request/response records; adam's approval policy
/// runs in the harness, so a policy that decides on its own (approved, or denied with a reason)
/// produces the same outcome: the step continues without an input request, announcing and
/// settling the one call.
#[tokio::test]
async fn does_not_park_on_automatic_approval_records() {
    for approved in [true, false] {
        let collector = EventCollector::new();
        let model = ScriptedModel::new(|_, _| {
            Ok(vec![
                tool_call("call-1", "bash", json!({ "command": "rm -rf /tmp/demo" })),
                finish(FinishReason::ToolCalls, ModelUsage::default()),
            ])
        });
        let mut bash = inline_tool("bash", json!({ "ok": true }));
        bash.approval = Some(Approval::Policy(Arc::new(move |_| {
            Box::pin(async move {
                Ok(if approved {
                    adam_definitions::approval::ApprovalStatus::Approved { reason: None }
                } else {
                    adam_definitions::approval::ApprovalStatus::Denied {
                        reason: Some("Blocked by policy.".into()),
                    }
                })
            })
        })));
        let harness = ToolLoopHarness::new(scripted_config(
            RunMode::Conversation,
            tool_map(vec![bash]),
            &model,
            &collector,
        ));
        let mut session = test_session();
        session.agent.system = "You are a test assistant.".into();

        let result = adam_context::scoped(
            test_context(),
            harness.run_step(session, Some(user_input("Delete the temp directory."))),
        )
        .await
        .unwrap();

        assert!(result.next.is_continue(), "{approved}: {:?}", result.next);
        assert!(events_of(&collector, "input.requested").is_empty());
        assert_eq!(events_of(&collector, "actions.requested").len(), 1);
        assert_eq!(events_of(&collector, "action.result").len(), 1);
        let history = history_json(&result.session);
        let history = history.as_array().unwrap();
        assert_eq!(history[0], user_message("Delete the temp directory."));
        let last = history.last().unwrap();
        assert_eq!(last["role"], json!("tool"), "{approved}: {history:?}");
        let result_part = last["content"]
            .as_array()
            .unwrap()
            .iter()
            .find(|part| part["type"] == json!("tool-result"))
            .expect("a tool result");
        assert_eq!(result_part["toolCallId"], json!("call-1"));
        if approved {
            assert_eq!(
                result_part["output"],
                json!({ "type": "json", "value": { "ok": true } })
            );
        } else {
            assert_eq!(result_part["output"]["type"], json!("execution-denied"));
            assert_eq!(result_part["output"]["reason"], json!("Blocked by policy."));
        }
    }
}

// --- framework context across durable steps ---------------------------------------------------

fn is_summary_request(request: &ModelRequest) -> bool {
    serde_json::to_string(&request.system)
        .unwrap()
        .contains(&crate::compaction_prompt::COMPACTION_SYSTEM_PROMPT[..40])
}

/// eve: "persists framework context across durable steps ($scenario, changed: $changed)", all
/// eight cases. For the compaction scenario eve mocks `compactMessages` to drop the two earlier
/// messages; adam runs its real summarizer on the first step (a low threshold that the restored
/// session raises again), so the first prompt starts from the summary instead.
#[tokio::test]
async fn persists_framework_context_across_durable_steps() {
    const VERIFICATION_ANNOUNCEMENT: &str = "[Task state]\n{\"tasks\":[{\"name\":\"analysis\",\"status\":\"pending\",\"taskId\":\"analysis\"},{\"name\":\"verification\",\"status\":\"pending\",\"taskId\":\"verification\"}]}";
    for scenario in ["plain", "client context", "compaction", "projected history"] {
        for changed in [false, true] {
            let turn_calls = StdArc::new(AtomicUsize::new(0));
            let counter = StdArc::clone(&turn_calls);
            let summaries = StdArc::new(AtomicUsize::new(0));
            let summary_log = StdArc::clone(&summaries);
            let model = ScriptedModel::new(move |request, _| {
                if is_summary_request(request) {
                    summary_log.fetch_add(1, Ordering::SeqCst);
                    return Ok(reply("summary", FinishReason::Stop));
                }
                Ok(if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    vec![
                        tool_call("cache-call", "add", json!({ "a": 20, "b": 22 })),
                        finish(FinishReason::ToolCalls, ModelUsage::default()),
                    ]
                } else {
                    reply("ok", FinishReason::Stop)
                })
            });
            let mut config = scripted_config(
                RunMode::Conversation,
                tool_map(vec![inline_tool("add", json!("42"))]),
                &model,
                &EventCollector::new(),
            );
            if scenario == "projected history" {
                config.history_projector = Some(Arc::new(|messages, _| {
                    messages
                        .iter()
                        .filter(|message| {
                            !serde_json::to_string(message)
                                .unwrap()
                                .contains("Previous answer")
                        })
                        .cloned()
                        .collect()
                }));
            }
            let harness = ToolLoopHarness::new(config);
            let ctx = delivery_context(adam_tasks::TaskDeliveryPhase::Initiating);
            let mut initial = test_session();
            initial.history = vec![
                ModelMessage::user_text("Previous request"),
                ModelMessage::assistant_text(if scenario == "compaction" {
                    "Previous answer ".repeat(400)
                } else {
                    "Previous answer".into()
                }),
            ]
            .into();
            if scenario == "compaction" {
                // Leave room for current framework instructions while the deliberately long
                // retained history still requires the real summarizer.
                initial.compaction.threshold = 1_000;
                initial.compaction.recent_window_size = 1;
            }
            let initial = set_harness_emission_state(
                &initial,
                &HarnessEmissionState {
                    session_started: true,
                    sequence: 1,
                    step_index: 0,
                    turn_id: "turn_1".into(),
                    ..HarnessEmissionState::default()
                },
            );
            let mut input = StepInput {
                context: Some(vec!["Current channel context".into()]),
                message: Some(UserContent::Text("Add 20 and 22.".into())),
                ..StepInput::default()
            };
            if scenario == "client context" {
                input = input.with_client_context(Some(vec!["Client context".into()]));
            }

            let first = adam_context::scoped(
                ctx.clone(),
                harness.run_step(record_background_task(initial, "analysis"), Some(input)),
            )
            .await
            .unwrap();

            let label = format!("{scenario}, changed: {changed}");
            assert_eq!(
                summaries.load(Ordering::SeqCst) > 0,
                scenario == "compaction",
                "{label}"
            );
            assert!(first.next.is_continue(), "{label}: {:?}", first.next);
            let first_prompt = prompt_json(&model);
            assert!(
                history_json(&first.session)
                    .as_array()
                    .unwrap()
                    .contains(&framework_message(
                        "context.state",
                        ANALYSIS_TASK_ANNOUNCEMENT
                    )),
                "{label}"
            );
            let next_state = if changed {
                VERIFICATION_ANNOUNCEMENT
            } else {
                ANALYSIS_TASK_ANNOUNCEMENT
            };
            let serialized = adam_context::serialize_context(&ctx.lock()).unwrap();
            let next_ctx = adam_context::share(
                adam_context::deserialize_context(
                    serde_json::from_value(serde_json::to_value(serialized).unwrap()).unwrap(),
                )
                .await
                .unwrap(),
            );
            let mut restored: HarnessSession =
                serde_json::from_value(serde_json::to_value(&first.session).unwrap()).unwrap();
            restored.compaction.threshold = 100_000;
            let restored = if changed {
                record_background_task(restored, "verification")
            } else {
                restored
            };

            adam_context::scoped(next_ctx.clone(), harness.run_step(restored, None))
                .await
                .unwrap();

            let next_prompt = prompt_json(&model);
            assert_eq!(
                next_prompt[..first_prompt.len()],
                first_prompt[..],
                "{label}"
            );
            assert_eq!(
                next_prompt
                    .iter()
                    .filter(|message| message["content"] == json!(ANALYSIS_TASK_ANNOUNCEMENT))
                    .count(),
                1,
                "{label}"
            );
            assert_eq!(
                history_state(&next_ctx).and_then(|state| state.task_state),
                Some(next_state.to_string()),
                "{label}"
            );
            if changed {
                assert_eq!(
                    next_prompt.last().unwrap(),
                    &framework_message("context.state", next_state),
                    "{label}"
                );
            } else {
                assert_eq!(
                    next_prompt.last().unwrap()["role"],
                    json!("tool"),
                    "{label}"
                );
            }
        }
    }
}
