//! Turn suppression tracking, failure-ticket attribution, and room mirroring
//! for [`T3Bridge`].

use super::*;

impl T3Bridge {
    pub(super) async fn record_suppressed_keys_locked(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        keys: Vec<String>,
    ) -> bool {
        self.record_suppressed_keys_with_transient_ticket_locked(wave, role, thread, keys, None)
            .await
    }

    pub(super) async fn record_suppressed_keys_with_transient_ticket_locked(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        keys: Vec<String>,
        transient_ticket: Option<&str>,
    ) -> bool {
        if keys.is_empty() {
            return true;
        }
        if !self
            .try_wave_observe(
                wave.clone(),
                role.clone(),
                Observation::turns_suppressed(
                    thread.clone(),
                    keys.iter().cloned().map(t3_to_suppression_key).collect(),
                ),
            )
            .await
        {
            let unsaved: Vec<String> = keys
                .into_iter()
                .filter(|k| Some(k.as_str()) != transient_ticket)
                .collect();
            if !unsaved.is_empty() {
                let _ = self.state.send(StateMsg::QueueUnsavedSuppressions {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    turn_keys: unsaved,
                });
            }
            return false;
        }
        let _ = self.state.send(StateMsg::AdvanceMirrorWatermark {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            seq: Seq::ORIGIN,
            turn_keys: keys,
            mark_suppressed: true,
            claimed_seqs: Vec::new(),
        });
        true
    }

    pub(super) async fn promote_suppressed_anchors_locked(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        suppression_keys: Vec<String>,
        run_ids: &[String],
    ) -> bool {
        let Some(suppressed_set) = self
            .flush_and_settled_turn_keys_locked(wave, role, thread)
            .await
        else {
            return false;
        };
        let all_run_tids = all_matching_run_ticket_ids(&suppressed_set, run_ids);
        let unresolved_run_ids = matching_run_ticket_ids_for_target(&suppressed_set, run_ids);
        let bound_keys = bind_ticket_anchor_keys(&all_run_tids, &suppression_keys);
        let missing: Vec<String> = suppression_keys
            .into_iter()
            .chain(resolve_ticket_ids(&unresolved_run_ids))
            .chain(bound_keys)
            .filter(|k| !k.is_empty() && !suppressed_set.contains(k))
            .fold(Vec::new(), |mut acc, k| {
                if !acc.contains(&k) {
                    acc.push(k);
                }
                acc
            });
        if missing.is_empty() {
            return true;
        }
        self.record_suppressed_keys_locked(wave, role, thread, missing)
            .await
    }

    pub(super) async fn flush_and_settled_turn_keys_locked(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
    ) -> Option<BTreeSet<String>> {
        if !self
            .ensure_journal_suppressions_hydrated_locked(wave, role, thread)
            .await
            && self.backend.get().is_some()
        {
            return None;
        }
        let (u_tx, u_rx) = oneshot::channel();
        let _ = self.state.send(StateMsg::PendingUnsavedSuppressions {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            reply: u_tx,
        });
        let unsaved = u_rx.await.unwrap_or_default();
        if !unsaved.is_empty()
            && !self
                .record_suppressed_keys_locked(wave, role, thread, unsaved)
                .await
        {
            return None;
        }
        let (sk_tx, sk_rx) = oneshot::channel();
        let _ = self.state.send(StateMsg::SettledTurnKeys {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            reply: sk_tx,
        });
        Some(sk_rx.await.unwrap_or_default())
    }

    pub(super) async fn handle_shell_failure_projection(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        shell: &Value,
        fetched_proj: Option<&Value>,
        attempt_state: &mut ShellActionAttemptState,
    ) -> bool {
        let (explicit_run_id, explicit_item_count) = shell_explicit_turn_target(shell);
        let Some(proj) = fetched_proj else {
            let _mirror_guard = self.mirror_lock.lock().await;
            let Some(settled_keys) = self
                .flush_and_settled_turn_keys_locked(wave, role, thread)
                .await
            else {
                return false;
            };
            let mut keys: Vec<String> =
                explicit_shell_suppression_keys(explicit_run_id.as_deref(), explicit_item_count)
                    .into_iter()
                    .filter(|k| !settled_keys.contains(k))
                    .collect();
            let mut transient_ticket: Option<String> = None;
            if explicit_item_count.is_none() {
                let ticket = reusable_attempt_ticket(
                    attempt_state.allocated_ticket_key.as_deref(),
                    &settled_keys,
                    explicit_run_id.as_deref(),
                )
                .or_else(|| next_failure_ticket_key(&settled_keys, explicit_run_id.as_deref()));
                if let Some(tk) = ticket {
                    attempt_state.allocated_ticket_key = Some(tk.clone());
                    transient_ticket = Some(tk.clone());
                    if !settled_keys.contains(&tk) && !keys.contains(&tk) {
                        keys.push(tk);
                    }
                }
            }
            return self
                .record_suppressed_keys_with_transient_ticket_locked(
                    wave,
                    role,
                    thread,
                    keys,
                    transient_ticket.as_deref(),
                )
                .await;
        };

        let unwrapped = unwrap_projection(proj);
        let proj_terminal_state = classify_projection_terminal_state(unwrapped);
        if let Some(plan) = plan_explicit_failure_turns(
            unwrapped,
            proj_terminal_state,
            explicit_run_id.as_deref(),
            explicit_item_count,
        ) {
            let _mirror_guard = self.mirror_lock.lock().await;
            let Some(settled_keys) = self
                .flush_and_settled_turn_keys_locked(wave, role, thread)
                .await
            else {
                return false;
            };
            let active_tickets = active_unmatched_tickets(Some(unwrapped), &settled_keys);
            let mut anchors = projection_run_ticket_anchors(unwrapped, &settled_keys);
            match plan {
                ExplicitFailurePlan::TargetAheadOfProjection { explicit_keys } => {
                    let mut keys: Vec<String> = explicit_keys
                        .into_iter()
                        .filter(|k| !settled_keys.contains(k))
                        .collect();
                    let mut transient_ticket: Option<String> = None;
                    if explicit_item_count.is_none() {
                        let ticket = reusable_attempt_ticket(
                            attempt_state.allocated_ticket_key.as_deref(),
                            &settled_keys,
                            explicit_run_id.as_deref(),
                        )
                        .or_else(|| {
                            next_failure_ticket_key(&settled_keys, explicit_run_id.as_deref())
                        });
                        if let Some(tk) = ticket {
                            attempt_state.allocated_ticket_key = Some(tk.clone());
                            transient_ticket = Some(tk.clone());
                            if !settled_keys.contains(&tk) && !keys.contains(&tk) {
                                keys.push(tk);
                            }
                        }
                    }
                    if !self
                        .record_suppressed_keys_with_transient_ticket_locked(
                            wave,
                            role,
                            thread,
                            keys,
                            transient_ticket.as_deref(),
                        )
                        .await
                    {
                        return false;
                    }
                    let closed_end = closed_turn_count_before_ahead_failure(
                        unwrapped,
                        explicit_run_id.as_deref(),
                        explicit_item_count,
                    );
                    if projection_slots_have_eligible_ticket(
                        unwrapped,
                        closed_end,
                        &active_tickets,
                        &anchors,
                    ) {
                        return true;
                    }
                    let checks = inspect_closed_turns_before_ahead_failure(
                        unwrapped,
                        explicit_run_id.as_deref(),
                        explicit_item_count,
                    );
                    return self
                        .execute_inspected_turns_locked(wave, role, thread, checks)
                        .await;
                }
                ExplicitFailurePlan::Matched {
                    target_pos,
                    target_run_ids,
                    target_lookup_keys,
                    mut turns,
                } => {
                    let all_direct_ids =
                        all_matching_run_ticket_ids(&settled_keys, &target_run_ids);
                    let unresolved_direct_ids =
                        matching_run_ticket_ids_for_target(&settled_keys, &target_run_ids);
                    for &tid in &all_direct_ids {
                        if !anchors.contains(&(target_pos, tid)) {
                            anchors.push((target_pos, tid));
                        }
                    }

                    let (wm_tx, wm_rx) = oneshot::channel();
                    let _ = self.state.send(StateMsg::MirrorState {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        turn_keys: target_lookup_keys,
                        reply: wm_tx,
                    });
                    let (_, target_already_settled, _, _) =
                        wm_rx
                            .await
                            .unwrap_or((Seq::ORIGIN, false, false, BTreeSet::new()));

                    let mut target_ticket_ids = all_direct_ids.clone();
                    let mut target_resolved_ids = unresolved_direct_ids;
                    let mut pre_tickets: Vec<PendingTicket> = active_tickets
                        .into_iter()
                        .filter(|t| !all_direct_ids.contains(&t.id))
                        .collect();

                    if explicit_run_id.is_some()
                        && all_direct_ids.is_empty()
                        && !target_already_settled
                        && let Some(idx) = pre_tickets.iter().rposition(|t| {
                            t.run_id.is_none()
                                && ticket_causally_eligible_at_pos(
                                    t,
                                    target_pos,
                                    &target_run_ids,
                                    &anchors,
                                )
                        })
                    {
                        let refined = pre_tickets.remove(idx);
                        target_ticket_ids.push(refined.id);
                        target_resolved_ids.push(refined.id);
                        if !anchors.contains(&(target_pos, refined.id)) {
                            anchors.push((target_pos, refined.id));
                        }
                    }

                    if target_pos > 0 && !pre_tickets.is_empty() {
                        let Some(consumed) = self
                            .suppress_turns_in_range_locked(
                                wave,
                                role,
                                thread,
                                unwrapped,
                                0,
                                target_pos,
                                None,
                                None,
                                false,
                                true,
                                &pre_tickets,
                                0,
                                &anchors,
                            )
                            .await
                        else {
                            return false;
                        };
                        pre_tickets.retain(|t| !consumed.contains(&t.id));
                    }

                    if all_direct_ids.is_empty()
                        && target_resolved_ids.is_empty()
                        && !target_already_settled
                        && let Some(matched_ticket) = pre_tickets.iter().find(|t| {
                            ticket_causally_eligible_at_pos(
                                t,
                                target_pos,
                                &target_run_ids,
                                &anchors,
                            )
                        })
                    {
                        target_ticket_ids.push(matched_ticket.id);
                        target_resolved_ids.push(matched_ticket.id);
                    }

                    if (!target_resolved_ids.is_empty() || !target_ticket_ids.is_empty())
                        && let Some(target_turn) = turns.iter_mut().find(|t| t.pos == target_pos)
                    {
                        let mut extra = resolve_ticket_ids(&target_resolved_ids);
                        if let Some(erid) = explicit_run_id.as_deref().filter(|s| !s.is_empty()) {
                            for &tid in &target_ticket_ids {
                                extra.push(format!("{FAILURE_TICKET_PREFIX}{tid}:run:{erid}"));
                            }
                        }
                        extra.extend(bind_ticket_anchor_keys(
                            &target_ticket_ids,
                            &target_turn.suppression_keys,
                        ));
                        for k in extra {
                            if !k.is_empty() {
                                if !target_turn.suppression_keys.contains(&k) {
                                    target_turn.suppression_keys.push(k.clone());
                                }
                                if let TurnMirrorCheck::Suppressed { turn_keys, .. } =
                                    &mut target_turn.check
                                    && !turn_keys.contains(&k)
                                {
                                    turn_keys.push(k);
                                }
                            }
                        }
                    }

                    return self
                        .execute_inspected_turns_locked(wave, role, thread, turns)
                        .await;
                }
            }
        }

        if projection_advanced_past_failure(unwrapped) {
            self.suppress_lagged_preterminal_failure(wave, role, thread, shell, unwrapped)
                .await
        } else {
            self.mirror_turns_from_projection(
                wave,
                role,
                thread,
                Some(shell),
                unwrapped,
                TerminalTurnState::Suppressed,
            )
            .await
        }
    }

    pub(super) async fn ensure_journal_suppressions_hydrated_locked(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
    ) -> bool {
        let (tx, rx) = oneshot::channel();
        let _ = self.state.send(StateMsg::HydrationStatus {
            wave: wave.clone(),
            role: role.clone(),
            thread: thread.clone(),
            reply: tx,
        });
        let already_hydrated = rx.await.unwrap_or(false);
        if already_hydrated {
            return true;
        }
        let Some(backend) = self.backend.get() else {
            return false;
        };
        let sys = self.cfg.system_principal.clone();
        let mut cursor = Seq::ORIGIN;
        let mut wave_state = WaveState::default();
        let mut reached_end = false;
        loop {
            let Ok(WireReply::Read(page)) = backend
                .call_as(
                    sys.clone(),
                    Read::stream(StreamId::Wave { wave: wave.clone() }, cursor, Some(500))
                        .into_wire(),
                )
                .await
            else {
                break;
            };
            let Some(last) = page.entries.last() else {
                reached_end = true;
                break;
            };
            if last.seq <= cursor {
                break;
            }
            cursor = last.seq;
            let count = page.entries.len();
            for env in &page.entries {
                if let Event::Wave(ev) = &env.event {
                    let meta = EntryMeta {
                        seq: env.seq,
                        at: env.at,
                        by: env.by.clone(),
                    };
                    wave_state.apply_event(ev, &meta);
                }
            }
            if count < 500 {
                reached_end = true;
                break;
            }
        }
        if reached_end {
            let matching = if is_t3_thread_id(thread) {
                wave_state
                    .worker_suppressed_keys_for_thread(role, thread)
                    .map(|set| {
                        set.iter()
                            .filter_map(suppression_key_to_t3)
                            .map(str::to_owned)
                            .collect()
                    })
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            let _ = self.state.send(StateMsg::ApplyHydratedSuppressions {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                turn_keys: matching,
            });
            return true;
        }
        false
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn suppress_turns_in_range_locked(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        unwrapped_projection: &Value,
        start_pos: usize,
        end_pos: usize,
        explicit_run_id: Option<&str>,
        explicit_item_count: Option<usize>,
        check_terminal_suppression: bool,
        filter_clean_runs: bool,
        tickets: &[PendingTicket],
        extra_unattributed_budget: usize,
        anchors: &[(usize, usize)],
    ) -> Option<Vec<usize>> {
        if tickets.is_empty() && extra_unattributed_budget == 0 {
            return Some(Vec::new());
        }
        let is_unattributed = explicit_run_id.is_none() && explicit_item_count.is_none();
        let candidates = collect_turn_candidates_in_range(
            unwrapped_projection,
            start_pos,
            end_pos,
            explicit_run_id,
            explicit_item_count,
        );
        if candidates.is_empty() {
            return Some(Vec::new());
        }
        let Some(backend) = self.backend.get() else {
            return Some(Vec::new());
        };
        let sys = self.cfg.system_principal.clone();
        let Ok(WireReply::WaveView(snap)) = backend
            .call_as(sys.clone(), WaveView { wave: wave.clone() }.into_wire())
            .await
        else {
            return None;
        };
        let room = rex_wave_waves::wave_room(wave, &snap.spec.project);
        let worker_principal = Principal::Worker {
            wave: wave.clone(),
            role: role.clone(),
        };
        let stream = StreamId::Room { room };

        let mut unsettled = Vec::new();
        for cand in candidates {
            if cand.suppression_keys.is_empty() {
                continue;
            }
            let (wm_tx, wm_rx) = oneshot::channel();
            let _ = self.state.send(StateMsg::MirrorState {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                turn_keys: cand.lookup_keys.clone(),
                reply: wm_tx,
            });
            let (watermark, already_settled, already_suppressed, claimed_direct_posts) = wm_rx
                .await
                .unwrap_or((Seq::ORIGIN, false, false, BTreeSet::new()));
            if already_suppressed {
                if !self
                    .promote_suppressed_anchors_locked(
                        wave,
                        role,
                        thread,
                        cand.suppression_keys,
                        &cand.run_ids,
                    )
                    .await
                {
                    return None;
                }
            } else if !already_settled {
                unsettled.push((cand, watermark, claimed_direct_posts));
            }
        }

        if is_unattributed && filter_clean_runs && !unsettled.is_empty() {
            let unsettled_terminal_suppressed = if check_terminal_suppression {
                let proj_term_state = classify_projection_terminal_state(unwrapped_projection);
                if let Some(term_lookup) =
                    terminal_suppressed_lookup_keys(unwrapped_projection, proj_term_state)
                {
                    let (wm_tx, wm_rx) = oneshot::channel();
                    let _ = self.state.send(StateMsg::MirrorState {
                        wave: wave.clone(),
                        role: role.clone(),
                        thread: thread.clone(),
                        turn_keys: term_lookup,
                        reply: wm_tx,
                    });
                    let (_, term_settled, _, _) =
                        wm_rx
                            .await
                            .unwrap_or((Seq::ORIGIN, false, false, BTreeSet::new()));
                    !term_settled
                } else {
                    false
                }
            } else {
                false
            };

            if unsettled_terminal_suppressed
                || unsettled.iter().any(|(c, _, _)| c.inherently_suppressed)
            {
                unsettled.retain(|(c, _, _)| c.inherently_suppressed);
            } else if !check_terminal_suppression {
                unsettled.retain(|(c, _, _)| !c.completed_cleanly);
            } else if unsettled.iter().all(|(c, _, _)| c.completed_cleanly)
                && any_turn_inherently_suppressed(unwrapped_projection)
            {
                unsettled.clear();
            } else if unsettled.iter().any(|(c, _, _)| !c.completed_cleanly)
                && unsettled.iter().any(|(c, _, _)| c.completed_cleanly)
            {
                unsettled.retain(|(c, _, _)| !c.completed_cleanly);
            }
        }

        let mut remaining_tickets: Vec<PendingTicket> = tickets.to_vec();
        let mut extra_remaining = extra_unattributed_budget;
        let mut consumed_ticket_ids: Vec<usize> = Vec::new();
        let mut newly_suppressed: Vec<String> = Vec::new();
        let mut pending_state_updates: Vec<(Seq, Vec<String>, bool, Vec<Seq>)> = Vec::new();

        for (cand, watermark, claimed_direct_posts) in unsettled {
            let compatible_ticket_pos = remaining_tickets
                .iter()
                .position(|t| ticket_causally_eligible_at_pos(t, cand.pos, &cand.run_ids, anchors));
            if compatible_ticket_pos.is_none() && extra_remaining == 0 {
                continue;
            }

            let mirror_match_spec = match &cand.check {
                TurnMirrorCheck::Unposted(c) => {
                    let mut exact_keys = Vec::new();
                    let mut legacy_keys = Vec::new();
                    for a in std::iter::once(&c.anchor).chain(c.alt_anchors.iter()) {
                        if let Ok(k) = mirror_idem_key(wave, role, thread, a) {
                            exact_keys.push(k);
                        }
                    }
                    for lba in &c.legacy_body_anchors {
                        if let Ok(k) = mirror_idem_key(wave, role, thread, lba)
                            && !legacy_keys.contains(&k)
                        {
                            legacy_keys.push(k);
                        }
                    }
                    let trimmed = truncate_with_notice(&c.text, 64 * 1024);
                    Some((exact_keys, legacy_keys, trimmed))
                }
                _ => None,
            };

            let can_claim_direct = cand.run_end_at > 0 || cand.next_turn_start_at.is_some();
            let mut cursor = watermark;
            let mut already_mirrored_in_room = false;
            let mut claimed_seqs = Vec::new();

            loop {
                let Ok(WireReply::Read(page)) = backend
                    .call_as(
                        sys.clone(),
                        Read::stream(stream.clone(), cursor, Some(500)).into_wire(),
                    )
                    .await
                else {
                    break;
                };
                let Some(last) = page.entries.last() else {
                    break;
                };
                if last.seq <= cursor {
                    break;
                }
                cursor = last.seq;
                for env in &page.entries {
                    if let Event::Room(RoomEvent::Posted {
                        body, idem, origin, ..
                    }) = &env.event
                    {
                        if let Some((ref exact_keys, ref legacy_keys, ref trimmed)) =
                            mirror_match_spec
                        {
                            if idem.as_ref().is_some_and(|k| exact_keys.contains(k)) {
                                claimed_seqs.push(env.seq);
                                already_mirrored_in_room = true;
                                break;
                            }
                            if env.by == worker_principal
                                && idem.as_ref().is_some_and(|k| legacy_keys.contains(k))
                                && body.as_str() == trimmed.as_str()
                                && !claimed_direct_posts.contains(&env.seq)
                            {
                                claimed_seqs.push(env.seq);
                                already_mirrored_in_room = true;
                                break;
                            }
                        }
                        let is_mirrored_row = *origin
                            == rex_wave_api::room::PostOrigin::MirroredTurn
                            || idem
                                .as_ref()
                                .is_some_and(rex_wave_waves::is_legacy_mirror_idem_key);
                        if can_claim_direct
                            && !is_mirrored_row
                            && env.by == worker_principal
                            && !claimed_direct_posts.contains(&env.seq)
                            && (cand.run_start_at == 0 || env.at.0 >= cand.run_start_at)
                        {
                            let post_after = (cand.run_end_at > 0 && env.at.0 > cand.run_end_at)
                                || cand.next_turn_start_at.is_some_and(|ns| env.at.0 >= ns);
                            if !post_after && (cand.tight_end_bound || claimed_seqs.is_empty()) {
                                claimed_seqs.push(env.seq);
                            }
                        }
                    }
                }
                if already_mirrored_in_room || page.entries.len() < 500 {
                    break;
                }
            }

            if !already_mirrored_in_room {
                let mut bound_extra = Vec::new();
                if let Some(pos) = compatible_ticket_pos {
                    let consumed = remaining_tickets.remove(pos);
                    consumed_ticket_ids.push(consumed.id);
                    bound_extra = bind_ticket_anchor_keys(&[consumed.id], &cand.suppression_keys);
                } else {
                    extra_remaining = extra_remaining.saturating_sub(1);
                }
                let mut turn_keys = cand.suppression_keys;
                for bk in bound_extra {
                    if !turn_keys.contains(&bk) {
                        turn_keys.push(bk);
                    }
                }
                for k in &turn_keys {
                    if !newly_suppressed.contains(k) {
                        newly_suppressed.push(k.clone());
                    }
                }
                pending_state_updates.push((watermark, turn_keys, true, claimed_seqs));
            } else {
                pending_state_updates.push((watermark, cand.suppression_keys, false, claimed_seqs));
            }
        }

        for rk in resolve_ticket_ids(&consumed_ticket_ids) {
            if !newly_suppressed.contains(&rk) {
                newly_suppressed.push(rk);
            }
        }
        if !self
            .record_suppressed_keys_locked(wave, role, thread, newly_suppressed)
            .await
        {
            return None;
        }
        for (seq, turn_keys, mark_suppressed, claimed_seqs) in pending_state_updates {
            let _ = self.state.send(StateMsg::AdvanceMirrorWatermark {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                seq,
                turn_keys,
                mark_suppressed,
                claimed_seqs,
            });
        }
        Some(consumed_ticket_ids)
    }

    pub(super) async fn suppress_lagged_preterminal_failure(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        shell: &Value,
        unwrapped_projection: &Value,
    ) -> bool {
        let _mirror_guard = self.mirror_lock.lock().await;
        let Some(settled_keys) = self
            .flush_and_settled_turn_keys_locked(wave, role, thread)
            .await
        else {
            return false;
        };
        let slot_count = projection_turn_slot_count(unwrapped_projection);
        if slot_count < 2 {
            return true;
        }
        let active_tickets = active_unmatched_tickets(Some(unwrapped_projection), &settled_keys);
        let anchors = projection_run_ticket_anchors(unwrapped_projection, &settled_keys);
        let (explicit_run_id, explicit_item_count) = shell_explicit_turn_target(shell);
        self.suppress_turns_in_range_locked(
            wave,
            role,
            thread,
            unwrapped_projection,
            0,
            slot_count - 1,
            explicit_run_id.as_deref(),
            explicit_item_count,
            true,
            true,
            &active_tickets,
            1,
            &anchors,
        )
        .await
        .is_some()
    }

    pub(super) async fn mirror_turns_from_projection(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        shell_hint: Option<&Value>,
        projection: &Value,
        terminal_state: TerminalTurnState,
    ) -> bool {
        let _mirror_guard = self.mirror_lock.lock().await;
        let Some(settled_keys) = self
            .flush_and_settled_turn_keys_locked(wave, role, thread)
            .await
        else {
            return false;
        };
        let unwrapped = unwrap_projection(projection);
        let active_tickets = active_unmatched_tickets(Some(unwrapped), &settled_keys);
        let anchors = projection_run_ticket_anchors(unwrapped, &settled_keys);
        let (shell_run_id, shell_item_count) = shell_hint
            .map(shell_explicit_turn_target)
            .unwrap_or((None, None));
        let (ahead_hold, ahead_run_id, ahead_item_count) = projection_has_ahead_suppression(
            unwrapped,
            &settled_keys,
            shell_run_id.as_deref(),
            shell_item_count,
        );
        if ahead_hold {
            let closed_end = closed_turn_count_before_ahead_failure(
                unwrapped,
                ahead_run_id.as_deref(),
                ahead_item_count,
            );
            if projection_slots_have_eligible_ticket(
                unwrapped,
                closed_end,
                &active_tickets,
                &anchors,
            ) {
                return true;
            }
            let checks = inspect_closed_turns_before_ahead_failure(
                unwrapped,
                ahead_run_id.as_deref(),
                ahead_item_count,
            );
            return self
                .execute_inspected_turns_locked(wave, role, thread, checks)
                .await;
        }
        let slot_count = projection_turn_slot_count(unwrapped);
        if !active_tickets.is_empty() {
            let consumed_pre = if slot_count >= 2 {
                let Some(consumed) = self
                    .suppress_turns_in_range_locked(
                        wave,
                        role,
                        thread,
                        unwrapped,
                        0,
                        slot_count - 1,
                        None,
                        None,
                        true,
                        true,
                        &active_tickets,
                        0,
                        &anchors,
                    )
                    .await
                else {
                    return false;
                };
                consumed
            } else {
                Vec::new()
            };
            let mut remaining_tickets: Vec<PendingTicket> = active_tickets
                .into_iter()
                .filter(|t| !consumed_pre.contains(&t.id))
                .collect();
            if slot_count >= 1 && terminal_state != TerminalTurnState::InProgress {
                let eligible_term = projection_slot_eligible_tickets(
                    unwrapped,
                    slot_count - 1,
                    &remaining_tickets,
                    &anchors,
                );
                if !eligible_term.is_empty() {
                    let Some(consumed_term) = self
                        .suppress_turns_in_range_locked(
                            wave,
                            role,
                            thread,
                            unwrapped,
                            slot_count - 1,
                            slot_count,
                            None,
                            None,
                            false,
                            false,
                            &eligible_term[..1],
                            0,
                            &anchors,
                        )
                        .await
                    else {
                        return false;
                    };
                    remaining_tickets.retain(|t| !consumed_term.contains(&t.id));
                }
            }
            if projection_slots_have_eligible_ticket(
                unwrapped,
                slot_count,
                &remaining_tickets,
                &anchors,
            ) {
                return true;
            }
        }
        let checks = inspect_turns_in_order(unwrapped, terminal_state);
        self.execute_inspected_turns_locked(wave, role, thread, checks)
            .await
    }

    pub(super) async fn execute_inspected_turns_locked(
        &self,
        wave: &WaveSlug,
        role: &RoleName,
        thread: &BbThreadId,
        checks: Vec<InspectedTurn>,
    ) -> bool {
        if checks.is_empty() {
            return true;
        }
        let Some(backend) = self.backend.get() else {
            return true;
        };
        let sys = self.cfg.system_principal.clone();
        let Ok(WireReply::WaveView(snap)) = backend
            .call_as(sys.clone(), WaveView { wave: wave.clone() }.into_wire())
            .await
        else {
            return false;
        };
        let room = rex_wave_waves::wave_room(wave, &snap.spec.project);
        let worker_principal = Principal::Worker {
            wave: wave.clone(),
            role: role.clone(),
        };
        let stream = StreamId::Room { room: room.clone() };

        for inspected in checks {
            let check = inspected.check;
            let lookup_keys = inspected.lookup_keys;
            let promotion_keys = inspected.suppression_keys;
            let inspected_run_ids = inspected.run_ids;
            let next_run_start_at = inspected.next_turn_start_at;
            let has_later_turn = inspected.has_later_turn;
            let is_suppressed = matches!(check, TurnMirrorCheck::Suppressed { .. });
            let allow_watermark_advance =
                !has_later_turn && next_run_start_at.is_none() && !is_suppressed;
            let turn_keys: Vec<String> = match &check {
                TurnMirrorCheck::Ignore => continue,
                TurnMirrorCheck::Suppressed { turn_keys, .. } => turn_keys.clone(),
                TurnMirrorCheck::PostedViaTool { run_key, .. } => run_key.iter().cloned().collect(),
                TurnMirrorCheck::Unposted(c) => {
                    let mut keys = vec![c.anchor.clone()];
                    keys.extend(c.alt_anchors.iter().cloned());
                    if let Some(rk) = &c.run_key {
                        keys.push(rk.clone());
                    }
                    keys
                }
            };

            let (wm_tx, wm_rx) = oneshot::channel();
            let _ = self.state.send(StateMsg::MirrorState {
                wave: wave.clone(),
                role: role.clone(),
                thread: thread.clone(),
                turn_keys: lookup_keys,
                reply: wm_tx,
            });
            let (watermark, already_settled, already_suppressed, claimed_direct_posts) = wm_rx
                .await
                .unwrap_or((Seq::ORIGIN, false, false, BTreeSet::new()));
            if already_settled {
                if (already_suppressed || is_suppressed)
                    && !self
                        .promote_suppressed_anchors_locked(
                            wave,
                            role,
                            thread,
                            if is_suppressed {
                                turn_keys
                            } else {
                                promotion_keys
                            },
                            &inspected_run_ids,
                        )
                        .await
                {
                    return false;
                }
                continue;
            }

            let mut cursor = watermark;
            let mut room_head = watermark;
            let mut safe_watermark = watermark;
            let mut watermark_pinned = !allow_watermark_advance;

            let settle_turn = |target_seq: Seq,
                               keys: Vec<String>,
                               mark_suppressed: bool,
                               claimed_seqs: Vec<Seq>| {
                let next_seq = if allow_watermark_advance {
                    target_seq
                } else {
                    watermark
                };
                let _ = self.state.send(StateMsg::AdvanceMirrorWatermark {
                    wave: wave.clone(),
                    role: role.clone(),
                    thread: thread.clone(),
                    seq: next_seq,
                    turn_keys: keys,
                    mark_suppressed,
                    claimed_seqs,
                });
            };

            let completed = match check {
                TurnMirrorCheck::Ignore => continue,
                TurnMirrorCheck::Suppressed {
                    run_start_at,
                    run_end_at,
                    tight_end_bound,
                    ..
                } => {
                    let can_claim_direct =
                        !has_later_turn || run_end_at > 0 || next_run_start_at.is_some();
                    let mut suppressed_claimed = Vec::new();
                    if can_claim_direct {
                        loop {
                            let Ok(WireReply::Read(page)) = backend
                                .call_as(
                                    sys.clone(),
                                    Read::stream(stream.clone(), cursor, Some(500)).into_wire(),
                                )
                                .await
                            else {
                                break;
                            };
                            let Some(last) = page.entries.last() else {
                                break;
                            };
                            if last.seq <= cursor {
                                break;
                            }
                            cursor = last.seq;
                            for env in &page.entries {
                                if env.by == worker_principal
                                    && let Event::Room(RoomEvent::Posted { idem, origin, .. }) =
                                        &env.event
                                {
                                    let is_mirrored_row = *origin
                                        == rex_wave_api::room::PostOrigin::MirroredTurn
                                        || idem
                                            .as_ref()
                                            .is_some_and(rex_wave_waves::is_legacy_mirror_idem_key);
                                    if !is_mirrored_row
                                        && !claimed_direct_posts.contains(&env.seq)
                                        && (run_start_at == 0 || env.at.0 >= run_start_at)
                                    {
                                        let post_after = (run_end_at > 0 && env.at.0 > run_end_at)
                                            || next_run_start_at.is_some_and(|ns| env.at.0 >= ns);
                                        if !post_after
                                            && (!has_later_turn
                                                || tight_end_bound
                                                || suppressed_claimed.is_empty())
                                        {
                                            suppressed_claimed.push(env.seq);
                                        }
                                    }
                                }
                            }
                            if page.entries.len() < 500 {
                                break;
                            }
                        }
                    }
                    if !turn_keys.is_empty()
                        && !self
                            .try_wave_observe(
                                wave.clone(),
                                role.clone(),
                                Observation::turns_suppressed(
                                    thread.clone(),
                                    turn_keys
                                        .iter()
                                        .cloned()
                                        .map(t3_to_suppression_key)
                                        .collect(),
                                ),
                            )
                            .await
                    {
                        let _ = self.state.send(StateMsg::QueueUnsavedSuppressions {
                            wave: wave.clone(),
                            role: role.clone(),
                            thread: thread.clone(),
                            turn_keys,
                        });
                        return false;
                    }
                    settle_turn(watermark, turn_keys, true, suppressed_claimed);
                    continue;
                }
                TurnMirrorCheck::PostedViaTool {
                    run_end_at,
                    tight_end_bound,
                    ..
                } => {
                    let mut tool_reached_end = false;
                    let mut tool_claimed = Vec::new();
                    loop {
                        let Ok(WireReply::Read(page)) = backend
                            .call_as(
                                sys.clone(),
                                Read::stream(stream.clone(), cursor, Some(500)).into_wire(),
                            )
                            .await
                        else {
                            return false;
                        };
                        let Some(last) = page.entries.last() else {
                            tool_reached_end = true;
                            break;
                        };
                        if last.seq <= cursor {
                            break;
                        }
                        cursor = last.seq;
                        for env in &page.entries {
                            if env.by == worker_principal
                                && let Event::Room(RoomEvent::Posted { idem, origin, .. }) =
                                    &env.event
                            {
                                let is_mirrored_row = *origin
                                    == rex_wave_api::room::PostOrigin::MirroredTurn
                                    || idem
                                        .as_ref()
                                        .is_some_and(rex_wave_waves::is_legacy_mirror_idem_key);
                                if !is_mirrored_row {
                                    let post_after = (run_end_at > 0 && env.at.0 > run_end_at)
                                        || next_run_start_at.is_some_and(|ns| env.at.0 >= ns);
                                    if post_after {
                                        watermark_pinned = true;
                                    } else if !claimed_direct_posts.contains(&env.seq)
                                        && (tight_end_bound || tool_claimed.is_empty())
                                    {
                                        tool_claimed.push(env.seq);
                                    }
                                }
                            }
                            if !watermark_pinned {
                                safe_watermark = env.seq;
                            }
                        }
                        if page.entries.len() < 500 {
                            tool_reached_end = true;
                            break;
                        }
                    }
                    if tool_reached_end {
                        settle_turn(safe_watermark, turn_keys, false, tool_claimed);
                    }
                    continue;
                }
                TurnMirrorCheck::Unposted(c) => c,
            };

            let Ok(idem_key) = mirror_idem_key(wave, role, thread, &completed.anchor) else {
                settle_turn(watermark, turn_keys, false, Vec::new());
                continue;
            };

            let mut exact_idem_keys = vec![idem_key.clone()];
            let mut legacy_trunc_keys = Vec::new();
            for alt in &completed.alt_anchors {
                if let Ok(ak) = mirror_idem_key(wave, role, thread, alt)
                    && !exact_idem_keys.contains(&ak)
                {
                    exact_idem_keys.push(ak);
                }
            }
            for lba in &completed.legacy_body_anchors {
                if let Ok(bk) = mirror_idem_key(wave, role, thread, lba)
                    && !legacy_trunc_keys.contains(&bk)
                {
                    legacy_trunc_keys.push(bk);
                }
            }

            let trimmed = truncate_with_notice(&completed.text, 64 * 1024);
            let mut already_posted = false;
            let mut reached_end = false;
            let mut claimed_seqs = Vec::new();
            let bounded_window = completed.tight_end_bound;
            loop {
                let Ok(WireReply::Read(page)) = backend
                    .call_as(
                        sys.clone(),
                        Read::stream(stream.clone(), cursor, Some(500)).into_wire(),
                    )
                    .await
                else {
                    return false;
                };
                let Some(last) = page.entries.last() else {
                    reached_end = true;
                    break;
                };
                if last.seq <= cursor {
                    break;
                };
                cursor = last.seq;
                room_head = last.seq;
                let count = page.entries.len();
                for env in &page.entries {
                    if let Event::Room(RoomEvent::Posted {
                        body, idem, origin, ..
                    }) = &env.event
                    {
                        if idem.as_ref().is_some_and(|k| exact_idem_keys.contains(k)) {
                            if !watermark_pinned {
                                safe_watermark = env.seq;
                            }
                            claimed_seqs.push(env.seq);
                            already_posted = true;
                            break;
                        }
                        let is_mirrored_row = *origin
                            == rex_wave_api::room::PostOrigin::MirroredTurn
                            || idem
                                .as_ref()
                                .is_some_and(rex_wave_waves::is_legacy_mirror_idem_key);
                        if is_mirrored_row {
                            if env.by == worker_principal
                                && idem.as_ref().is_some_and(|k| legacy_trunc_keys.contains(k))
                                && body.as_str() == trimmed
                                && !claimed_direct_posts.contains(&env.seq)
                            {
                                if !watermark_pinned {
                                    safe_watermark = env.seq;
                                }
                                claimed_seqs.push(env.seq);
                                already_posted = true;
                                break;
                            }
                        } else if env.by == worker_principal
                            && !claimed_direct_posts.contains(&env.seq)
                            && (completed.run_start_at == 0 || env.at.0 >= completed.run_start_at)
                        {
                            let post_after_run = (completed.run_end_at > 0
                                && env.at.0 > completed.run_end_at)
                                || next_run_start_at.is_some_and(|ns| env.at.0 >= ns);
                            if post_after_run {
                                watermark_pinned = true;
                            } else {
                                if !watermark_pinned {
                                    safe_watermark = env.seq;
                                }
                                claimed_seqs.push(env.seq);
                                already_posted = true;
                                if !bounded_window {
                                    break;
                                }
                            }
                        }
                    }
                    if !watermark_pinned {
                        safe_watermark = env.seq;
                    }
                }
                if already_posted && !bounded_window {
                    break;
                }
                if count < 500 {
                    reached_end = true;
                    break;
                }
            }

            if !already_posted && !reached_end {
                return false;
            }

            if already_posted {
                settle_turn(safe_watermark, turn_keys, false, claimed_seqs);
                continue;
            }

            let Ok(body) = Body::parse(trimmed) else {
                settle_turn(safe_watermark, turn_keys, false, Vec::new());
                continue;
            };
            let post_cmd =
                RoomPost::mirrored_turn(RoomRef::Id { id: room.clone() }, body, idem_key);
            let first_try = backend
                .call_as(worker_principal.clone(), post_cmd.clone().into_wire())
                .await;
            let post_res = match first_try {
                Err(ApiError::Denied { .. }) => {
                    let _ = backend
                        .call_as(
                            sys.clone(),
                            RoomEnsure {
                                room: RoomRef::Id { id: room.clone() },
                                topic: None,
                                origin: Some(RoomOrigin::Wave { wave: wave.clone() }),
                            }
                            .into_wire(),
                        )
                        .await;
                    let _ = backend
                        .call_as(
                            sys.clone(),
                            RoomJoin {
                                room: RoomRef::Id { id: room.clone() },
                                member: Some(worker_principal.clone()),
                                handle: Handle::parse(role.as_str()).ok(),
                            }
                            .into_wire(),
                        )
                        .await;
                    backend
                        .call_as(worker_principal.clone(), post_cmd.into_wire())
                        .await
                }
                other => other,
            };
            if let Ok(WireReply::RoomPost(posted)) = post_res {
                let posted_head =
                    if !watermark_pinned && posted.seq.0 == room_head.0.saturating_add(1) {
                        posted.seq
                    } else {
                        safe_watermark
                    };
                settle_turn(posted_head, turn_keys, false, vec![posted.seq]);
            } else {
                return false;
            }
        }
        true
    }
}
